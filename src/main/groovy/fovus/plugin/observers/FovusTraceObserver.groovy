package fovus.plugin.observers

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.Session
import nextflow.exception.AbortOperationException
import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import fovus.plugin.FovusConfig
import fovus.plugin.FovusExecutor
import fovus.plugin.FovusPipelineCache
import fovus.plugin.FovusUtil
import fovus.plugin.job.FovusJobClient
import fovus.plugin.job.FovusJobConfig
import fovus.plugin.job.FovusJobConfigBuilder
import fovus.plugin.pipeline.FovusPipeline
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.pipeline.FovusPipelineStatus
import fovus.plugin.pipeline.ResourceConfiguration
import fovus.plugin.nio.FovusFileSystemProvider
import fovus.plugin.nio.FovusPath
import fovus.plugin.nio.LibraryLister
import fovus.plugin.storage.CliLibraryLister
import fovus.plugin.storage.WorkDirStorage
import fovus.plugin.storage.WorkDirStorageFactory
import fovus.plugin.util.FovusEnvironment
import nextflow.trace.TraceObserverV2
import nextflow.trace.event.TaskEvent

import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.Function

@Slf4j
@CompileStatic
class FovusTraceObserver implements TraceObserverV2 {

    private final Session session
    private final FovusConfig fovusConfig
    private final FovusPipelineClient pipelineClient
    private final FovusJobClient jobClient
    private volatile boolean hasFlowError = false
    private volatile TaskEvent lastFlowErrorEvent
    // session.abort() can cause onFlowComplete to fire from two threads concurrently;
    // this guard ensures the pipeline status update and headnode cleanup run exactly once.
    private final AtomicBoolean isCompletionReported = new AtomicBoolean(false)
    private final AtomicBoolean isPreConfigSent = new AtomicBoolean(false)
    private final Map<String, ResourceConfiguration> resourceConfigurations = new ConcurrentHashMap<>()
    @PackageScope
    final Set<String> unresolvedBenchmarkProcesses = ConcurrentHashMap.newKeySet()
    private final Set<String> unnamedBenchmarkProcesses = ConcurrentHashMap.newKeySet()
    private final Map<String, String> presetErrors = new ConcurrentHashMap<>()

    FovusTraceObserver(Session session) {
        this(session, FovusConfig.fromSession(session))
    }

    private FovusTraceObserver(Session session, FovusConfig fovusConfig) {
        this(session, fovusConfig, new FovusPipelineClient(), new FovusJobClient(fovusConfig))
    }

    @PackageScope
    FovusTraceObserver(Session session, FovusConfig fovusConfig, FovusPipelineClient pipelineClient,
                       FovusJobClient jobClient) {
        this.session = session
        this.fovusConfig = fovusConfig
        this.pipelineClient = pipelineClient
        this.jobClient = jobClient
    }

    @Override
    void onFlowCreate(Session session) {
        log.info "Pipeline is starting! 🚀"
        final pipelineId = FovusPipelineCache.getOrCreatePipelineId(this.pipelineClient, fovusConfig,
                                                                    fovusConfig.getPipelineName(), session?.getCommandLine())

        final isHostedMode = FovusEnvironment.isHostedMode()
        attachMountModeLibraryListing(session?.getWorkDir(), isHostedMode, new CliLibraryLister(fovusConfig))
        prepareDirectModeStorage(session?.getWorkDir(), isHostedMode, pipelineId,
                { Path workDir -> WorkDirStorageFactory.create(workDir, isHostedMode, fovusConfig) } as Function<Path, WorkDirStorage>)
    }

    /**
     * Direct mode: connect the {@code fovus://} work directory now, before the script runs, so that an operator
     * evaluated before the first process (e.g. {@code collectFile}, which writes under {@code workDir}) can use
     * it. The executor prepares the same storage again when it registers, which is then a no-op. Mount mode and
     * Fovus-hosted runs are left to the executor. A failure (a work directory the factory rejects, credentials
     * that cannot be fetched) is thrown, but Nextflow only logs an observer's exception at debug level: nothing is
     * attached, and the run stops later -- when the executor registers and hits the same failure, or earlier, when
     * an operator finds no S3 client attached.
     */
    @PackageScope
    static void prepareDirectModeStorage(Path workDir, boolean isHostedMode, String pipelineId,
                                         Function<Path, WorkDirStorage> storageFactory) {
        if (isHostedMode || !(workDir instanceof FovusPath)) return
        storageFactory.apply(workDir).prepare(pipelineId)
    }

    /**
     * Mount mode outside Fovus: list the Library from the start, so the script can check a {@code fovus://} Library
     * input before the executor registers. Direct mode attaches it with the S3 client, and on the pipeline host the
     * Library is mounted.
     */
    @PackageScope
    static void attachMountModeLibraryListing(Path workDir, boolean isHostedMode, LibraryLister lister) {
        if (isHostedMode || workDir == null || workDir instanceof FovusPath) return
        FovusFileSystemProvider.installed().attachLibraryLister(lister)
    }

    /**
     * Nextflow calls this for every process the workflow uses, with its withName and withLabel
     * settings already applied. Only processes on the Fovus executor are kept, keyed by name.
     */
    @Override
    void onProcessCreate(TaskProcessor process) {
        try {
            if (!(process.getExecutor() instanceof FovusExecutor)) return

            final leftOutKeys = new HashSet<String>()
            final ext = resolveFirstAttemptExt(process, leftOutKeys)
            final configuration = parseExtensionObject(ext, process.getName(), leftOutKeys)
            resourceConfigurations.put(process.getName(), configuration)

            if (benchmarkKeyOf(ext, leftOutKeys) in leftOutKeys) {
                unresolvedBenchmarkProcesses.add(process.getName())
            } else if (!('jobConfigFile' in leftOutKeys)) {
                final taskConfig = process.createTaskPreview().getConfig()
                if (!('preset' in leftOutKeys)) {
                    readPreset(ext, taskConfig, configuration)
                }
                if (!FovusJobConfig.namesBenchmark(ext, taskConfig)) {
                    unnamedBenchmarkProcesses.add(process.getName())
                }
            }
        } catch (Exception e) {
            log.warn "[FOVUS] Cannot read the resource configuration of process ${process?.getName()}: ${e.message}"
        }
    }

    /**
     * Fovus applies no preset to a pre-configuration, so the settings of the preset are sent with it. As for the job,
     * the ext and the disk directive come first. A preset that cannot be used is kept, so the run stops before its
     * first job.
     */
    private void readPreset(Map<String, Object> ext, TaskConfig taskConfig, ResourceConfiguration configuration) {
        if (ext.jobConfigFile || taskConfig.get('jobConfigFile')) return

        try {
            final reference = FovusJobConfig.benchmarkReference(ext, taskConfig, configuration.processName)
            if (!reference.preset) return

            final presetConfig = FovusJobConfigBuilder.fromJsonString(
                    jobClient.getPresetJobConfig(reference.benchmark, reference.preset))
            if (configuration.storageGiB == null) {
                configuration.storageGiB = diskGiBOf(taskConfig)
            }
            configuration.fillUnsetFrom(presetConfig)
        } catch (Exception e) {
            presetErrors.put(configuration.processName, e.message)
        }
    }

    // Null when the process has no disk directive, or one that needs the inputs of a task.
    private static Integer diskGiBOf(TaskConfig taskConfig) {
        try {
            return taskConfig.getDisk()?.toGiga()?.toInteger() ?: null
        } catch (Exception e) {
            log.debug "[FOVUS] Cannot read the disk directive before its task starts: ${e.message}"
            return null
        }
    }

    @Override
    void onFlowBegin() {
        hasFlowError = false
        lastFlowErrorEvent = null
        final pipeline = pipelineClient.getPipeline()
        final configurationError = presetErrors ? presetErrors.values().toSet().sort().join('\n') : findMissingBenchmarkError(pipeline)
        if (configurationError) {
            // Nextflow swallows an exception of an observer, so only an abort stops the run before its first job.
            log.error configurationError
            session.abort(new AbortOperationException(configurationError))
            return
        }
        try {
            // A cached re-run reuses a finished pipeline, and Fovus creates no cluster for one until it is RUNNING.
            pipelineClient.updatePipelineStatus(fovusConfig, pipeline, FovusPipelineStatus.RUNNING,
                                                session?.getCommandLine())
        } finally {
            sendPreConfigOnce(pipeline)
        }
    }

    /**
     * The error for processes that name no benchmark when their pipeline has none either, else null. Only Fovus knows
     * the benchmark of a reused or Fovus-hosted pipeline, and its answer is the same for every unnamed process, so one
     * lookup is enough.
     */
    private String findMissingBenchmarkError(FovusPipeline pipeline) {
        if (unnamedBenchmarkProcesses.isEmpty()) return null

        final processNames = unnamedBenchmarkProcesses.sort()
        final defaultConfig = jobClient.getDefaultJobConfig(null, pipeline.getPipelineId(), processNames.first())
        return FovusJobConfig.isEmptyConfig(defaultConfig) ? FovusJobConfig.missingBenchmarkMessage(processNames) : null
    }

    /**
     * Runs from {@code onFlowBegin} because by then every process has been created and no task can
     * start until the observers return, so Fovus gets the configurations before the first job. It is
     * sent once because each call re-triggers the backend's pre-configuration.
     */
    private void sendPreConfigOnce(FovusPipeline pipeline) {
        if (session?.isPreview()) {
            log.info "[FOVUS] Preview mode: skipping resource pre-configuration because no jobs will run"
            return
        }
        if (!isPreConfigSent.compareAndSet(false, true)) return

        try {
            warnIfOneBenchmarkForAll()
            final nextflowConfig = FovusUtil.readNextflowConfig(session?.getConfigFiles())
            pipelineClient.preConfigResources(fovusConfig, pipeline,
                                              new ArrayList<>(new LinkedHashSet<>(resourceConfigurations.values())),
                                              nextflowConfig)
        } catch (Exception e) {
            log.warn "[FOVUS] Cannot configure pipeline resources: ${e.message}"
        }
    }

    private void warnIfOneBenchmarkForAll() {
        if (fovusConfig.getBenchmark() == null) return

        final countedBenchmarkNames = resourceConfigurations
                .findAll { name, configuration -> !(name in unresolvedBenchmarkProcesses) }
                .values()
                .collect { it.benchmarkingProfileName }
        if (countedBenchmarkNames.isEmpty() || countedBenchmarkNames.any { it == null }) return

        final distinctBenchmarkNames = countedBenchmarkNames.collect { normalizeBenchmarkName(it) }.toSet()
        if (distinctBenchmarkNames.size() != 1 || distinctBenchmarkNames.first() in DEFAULT_BENCHMARK_NAMES) return

        log.warn "[FOVUS] Every process names the benchmark ${countedBenchmarkNames.first().trim()}, so it overrides " +
                 "the pipeline benchmark (`fovus.benchmark`) for every process: the process map and the baseline are not used"
    }

    private static String normalizeBenchmarkName(String name) {
        return name.replaceAll(/\s+/, '').toLowerCase()
    }

    @Override
    void onFlowComplete() {
        if (!isCompletionReported.compareAndSet(false, true)) return

        final boolean isFailed = hasFlowError || session.isAborted()
        log.trace "[FOVUS] Pipeline completed with status ${isFailed ? 'FAILED' : 'COMPLETED'}"

        final status = isFailed ? FovusPipelineStatus.FAILED : FovusPipelineStatus.COMPLETED
        pipelineClient.updatePipelineStatus(fovusConfig, pipelineClient.getPipeline(), status,
                                            session?.getCommandLine())
    }

    @Override
    void onFlowError(TaskEvent event) {
        hasFlowError = true
        lastFlowErrorEvent = event
        log.trace "[FOVUS] Failure detected for task `${event?.handler?.task?.lazyName() ?: 'unknown'}`"
    }

    @PackageScope
    boolean hasFlowErrorState() {
        return hasFlowError
    }

    @PackageScope
    TaskEvent getLastFlowErrorEvent() {
        return lastFlowErrorEvent
    }

    /**
     * Read the {@code ext} of a process the way its first task attempt sees it: closures run with the
     * script's {@code params} and functions and with {@code task.attempt == 1}. A key whose closure
     * throws, or whose value is not resolved (for instance it needs a task's input), is left out so
     * the job resolves it at submission. Only the keys pre-configuration reads are evaluated.
     *
     * An unresolved {@code benchmark} also drops {@code benchmarkingProfileName}, so the profile name
     * the user replaced is never used in its place.
     *
     * @param leftOutKeys filled in with the keys that were left out
     * @return the resolved keys, empty when the process sets no ext
     */
    @PackageScope
    static Map<String, Object> resolveFirstAttemptExt(TaskProcessor process, Set<String> leftOutKeys = new HashSet<String>()) {
        final Map<String, Object> lazyExt = process.createTaskPreview().getConfig().get('ext') as Map<String, Object>
        final resolvedExt = new LinkedHashMap<String, Object>()
        for (final String key : lazyExt.keySet().findAll { it in PRE_CONFIGURATION_EXT_KEYS }) {
            try {
                final value = lazyExt.get(key)
                if (ResourceConfiguration.isResolvedValue(value)) {
                    resolvedExt.put(key, value)
                } else {
                    leftOutKeys.add(key)
                    logLeftOut(key, process.getName(), "its value is not resolved")
                }
            } catch (Exception e) {
                leftOutKeys.add(key)
                logLeftOut(key, process.getName(), e.message)
            }
        }
        if ('benchmark' in leftOutKeys) {
            resolvedExt.remove('benchmarkingProfileName')
        }
        return resolvedExt
    }

    private static void logLeftOut(String key, String processName, String reason) {
        log.warn "[FOVUS] Leaving ext.${key} of process ${processName} out of the pre-configuration: " +
                 "${reason}; the job resolves it at submission"
    }

    private static final Set<String> DEFAULT_BENCHMARK_NAMES = ['default', 'defaultcpu', 'defaultgpu'] as Set<String>

    // The key whose value names the benchmark: ext.benchmark wins, also when it was left out, unless it is blank.
    private static String benchmarkKeyOf(Map ext, Set<String> leftOutKeys) {
        final benchmark = ext.get('benchmark')
        final isBlank = benchmark == null || (benchmark instanceof CharSequence && benchmark.toString().isBlank())
        return !isBlank || 'benchmark' in leftOutKeys ? 'benchmark' : 'benchmarkingProfileName'
    }

    // Every ext key parseExtensionObject reads; a key missing here is never evaluated for pre-configuration.
    private static final Set<String> PRE_CONFIGURATION_EXT_KEYS = [
            'benchmark', 'benchmarkingProfileName', 'preset', 'jobConfigFile', 'allowPreemptible', 'computingDevice',
            'enableHyperthreading', 'maxvCpu', 'maxGpu', 'minGpu', 'minGpuMemGiB', 'minvCpu', 'minvCpuMemGiB',
            'supportedCpuArchitectures', 'timeToCostPriorityRatio', 'isResumableWorkload',
            'isHybridStrategyAllowed', 'isMultiRegionScalingAllowed', 'walltimeHours', 'storageGiB',
            'isMemoryAutoRetryEnabled', 'storageConnectors', 'allowedRegionList'] as Set<String>

    /**
     * @param processName the process the ext belongs to, named in warnings
     * @param ext the resolved ext; null is read as an empty ext
     * @param leftOutKeys the keys left out when the ext was resolved; the benchmark key is added when its
     *        value is not resolved text
     * @return the configuration of the process, without a benchmarking profile name when the ext has
     *         none that is resolved text
     */
    static ResourceConfiguration parseExtensionObject(Map ext, String processName,
                                                      Set<String> leftOutKeys = new HashSet<String>()) {
        ext = ext ?: [:]

        def resourceConfig = new ResourceConfiguration(processName: processName)
        final benchmarkKey = benchmarkKeyOf(ext, leftOutKeys)
        final benchmarkName = ext.get(benchmarkKey)
        final isBlankName = benchmarkName instanceof CharSequence && benchmarkName.toString().isBlank()
        if (benchmarkName instanceof CharSequence && !isBlankName && ResourceConfiguration.isResolvedValue(benchmarkName)) {
            // Pre-configuration takes a benchmark without its preset.
            resourceConfig.benchmarkingProfileName = benchmarkName.toString().split(':', 2).first()
        } else if (benchmarkName != null && !isBlankName) {
            leftOutKeys.add(benchmarkKey)
            log.warn "[FOVUS] Leaving ext.${benchmarkKey} of process ${processName} out of the pre-configuration: " +
                     "it is not resolved text"
        }
        // A JSON job config file is one of the sources a job takes its connectors from, so the
        // payload has to carry those as well; an `ext.storageConnectors` entry below still
        // overrides them, exactly as it does for the job itself.
        final jobConfigFromFile = readJobConfigFile(ext.get("jobConfigFile"))
        resourceConfig.storageConnectors = FovusJobConfig.resolveStorageConnectors(null, jobConfigFromFile?.storageConnectors) ?: null
        // The region limit follows the same rule: a job config file can set it for the job, and an
        // `ext.allowedRegionList` entry below overrides it.
        resourceConfig.allowedRegionList = jobConfigFromFile?.constraints?.jobConstraints?.allowedRegionList ?: null

        ext.forEach { key, value ->
            switch (key) {
                case "allowPreemptible":
                    if (value instanceof Boolean) {
                        resourceConfig.allowPreemptible = value
                    }
                    break
                case "computingDevice":
                    if (value instanceof String) {
                        if (value.toLowerCase().contains("gpu"))
                            resourceConfig.computingDevice = "cpu + gpu"
                        else
                            resourceConfig.computingDevice = "cpu"
                    }
                    break
                case "enableHyperthreading":
                    if (value instanceof Boolean) {
                        resourceConfig.enableHyperthreading = value
                    }
                    break
                case "maxvCpu":
                    if (value instanceof Number) {
                        resourceConfig.maxvCpu = value
                    }
                    break
                case "maxGpu":
                    if (value instanceof Number) {
                        resourceConfig.maxGpu = value
                    }
                    break
                case "minGpu":
                    if (value instanceof Number) {
                        resourceConfig.minGpu = value
                    }
                    break
                case "minGpuMemGiB":
                    if (value instanceof Number) {
                        resourceConfig.minGpuMemGiB = value
                    }
                    break
                case "minvCpu":
                    if (value instanceof Number) {
                        resourceConfig.minvCpu = value
                    }
                    break
                case "minvCpuMemGiB":
                    if (value instanceof Number) {
                        resourceConfig.minvCpuMemGiB = value
                    }
                    break
                case "supportedCpuArchitectures":
                    try {
                        def supportedArchList = []
                        final supportedArchString = value.toString().toLowerCase()
                        if (supportedArchString.contains("x86-64"))
                            supportedArchList << "x86-64"
                        if (supportedArchString.contains("arm-64"))
                            supportedArchList << "arm-64"

                        if (supportedArchList.size() > 0)
                            resourceConfig.supportedCpuArchitectures = supportedArchList as String[]

                    } catch (Exception e) {
                        // Do nothing
                    }
                    break
                case "timeToCostPriorityRatio":
                    if (value instanceof CharSequence) {
                        resourceConfig.timeToCostPriorityRatio = value.toString()
                    } else {
                        log.warn "[FOVUS] Ignoring ext.timeToCostPriorityRatio of process ${processName} " +
                                 "because it is not text"
                    }
                    break
                case "isResumableWorkload":
                    if (value instanceof Boolean) {
                        resourceConfig.isResumableWorkload = value
                    }
                    break
                case "isHybridStrategyAllowed":
                    if (value instanceof Boolean) {
                        resourceConfig.isHybridStrategyAllowed = value
                    }
                    break
                case "isMultiRegionScalingAllowed":
                    if (value instanceof Boolean) {
                        resourceConfig.isMultiRegionScalingAllowed = value
                    }
                    break
                case "allowedRegionList":
                    if (value == null) break
                    if (value instanceof List && value.every { it instanceof CharSequence }) {
                        if (!value.isEmpty()) {
                            resourceConfig.allowedRegionList = value.collect { it.toString() }
                        }
                    } else {
                        log.warn "[FOVUS] Ignoring ext.allowedRegionList of process ${processName} " +
                                 "because it is not a list of text"
                    }
                    break
                case "walltimeHours":
                    if (value instanceof Number) {
                        resourceConfig.walltimeHours = value
                    }
                    break
                case "storageGiB":
                    if (value instanceof Number) {
                        resourceConfig.storageGiB = value
                    }
                    break
                case "isMemoryAutoRetryEnabled":
                    if (value instanceof Boolean) {
                        resourceConfig.isMemoryAutoRetryEnabled = value
                    }
                    break;
                case "storageConnectors":
                    // Connectors are resolved and validated exactly as they are for a job, so the
                    // pre-config-resources payload carries the same names the jobs will be created
                    // with. The resolver warns about a value that is not a list and that value is
                    // then left alone, so the job config file connectors above stay in place.
                    final connectors = FovusJobConfig.resolveStorageConnectors(value, null)
                    if (value instanceof List) {
                        // An empty list is assigned too: `ext.storageConnectors = []` clears the
                        // pipeline-wide connectors for this process and has to survive the merge.
                        resourceConfig.storageConnectors = connectors
                    }
                    break
                default:
                    break
            }
        }

        return resourceConfig
    }

    /**
     * Reads the JSON job config file a process names in `ext.jobConfigFile`, so pre-configuration
     * can carry the connectors and the region limit that the job itself will use.
     *
     * A file that cannot be read or parsed is ignored: the job path reports that failure with far
     * better context.
     *
     * @return the parsed job config, or null when the process names no file or it cannot be read
     */
    private static FovusJobConfig readJobConfigFile(Object jobConfigFilePath) {
        if (!jobConfigFilePath) return null

        try {
            return FovusJobConfigBuilder.fromJsonFile(jobConfigFilePath as String)
        } catch (Exception e) {
            log.trace "[FOVUS] Cannot read job config file ${jobConfigFilePath}: ${e.message}"
            return null
        }
    }
}
