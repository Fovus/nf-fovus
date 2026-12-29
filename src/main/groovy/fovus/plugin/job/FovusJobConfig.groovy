package fovus.plugin.job

import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import fovus.plugin.FovusUtil
import fovus.plugin.util.BenchmarkReference
import groovy.json.JsonGenerator
import groovy.json.JsonOutput
import groovy.transform.Canonical
import groovy.transform.CompileStatic
import groovy.transform.MapConstructor
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.processor.TaskConfig
import nextflow.processor.TaskRun

import java.nio.file.Files
import java.nio.file.Path
import java.util.regex.Pattern

/**
 * Configurations for Fovus job.
 *
 * Precedences of configuration (highest to lowest):
 *   <li><b>Process-level overrides</b> in {@code ext}: explicit settings on the Nextflow process.</li>
 *   <li><b>JSON job config file</b>: provide default configuration values for a single process. Usage: Specify the path to the JSON job config file via {@code ext.jobConfigFile}.</li>
 *   <li><b>Preset</b>: When the JSON was not specified for a process and {@code ext.preset} names a preset of its benchmark, the settings of that preset.</li>
 *   <li><b>Benchmark's defaults</b>: When the JSON was not specified for a process, the configuration is the default Fovus returns for the pipeline process, using the explicit benchmark name when there is one.</li>
 */
@Slf4j
@CompileStatic
class FovusJobConfig {

    @JsonDeserialize(using = EnvironmentDeserializer)
    Environment environment
    Constraints constraints
    Objective objective
    Workload workload


    boolean isSearchOutputKeywordsEnabled = false
    KeywordSearchInput keywordSearchInput
    /**
     * Storage connectors the job may use. Optional: defaults to an empty list when absent or null.
     * Only the name shape is checked locally; the connector is resolved and the entitlement is
     * checked server side at submission time.
     */
    @JsonDeserialize(using = StorageConnectorsDeserializer)
    List<String> storageConnectors = []
    String jobName
    FovusJobClient jobClient

    /** A storage connector name: letters, digits and hyphens only. */
    private static final Pattern STORAGE_CONNECTOR_NAME = Pattern.compile('^[a-zA-Z0-9-]+$')

    /** Fovus reads this benchmark name as no name at all. */
    private static final String UNNAMED_BENCHMARK = 'Default'

    private final TaskRun task

    void setEnvironment(Environment environment) {
        this.environment = environment
    }

    void setConstraints(Constraints constraints) {
        this.constraints = constraints
    }

    void setWorkload(Workload workload) {
        this.workload = workload
    }

    void setObjective(Objective objective) {
        this.objective = objective
    }

    void setJobName(String jobName) {
        this.jobName = jobName
    }

    void setIsSearchOutputKeywordsEnabled(boolean isSearchOutputKeywordsEnabled) {
        this.isSearchOutputKeywordsEnabled = isSearchOutputKeywordsEnabled
    }

    void setKeywordSearchInput(KeywordSearchInput keywordSearchInput) {
        this.keywordSearchInput = keywordSearchInput
    }

    void setStorageConnectors(List<String> storageConnectors) {
        this.storageConnectors = storageConnectors ?: [] as List<String>
    }

    void setRunCommand(String runCmd) {
        this.workload.runCommand = runCmd
    }

    FovusJobConfig(){}

    FovusJobConfig(FovusJobClient jobClient, TaskRun task, String pipelineId, String processName) {
        def extension = task.config.get('ext') as Map<String, Object>
        def jobConfigFilePath = (extension?.jobConfigFile != null)
                ? extension.jobConfigFile
                : task.config.get('jobConfigFile')

        def explicitName = explicitBenchmarkName(extension, task.config)
        final reference = benchmarkReference(extension, task.config, processName)
        def fovusJobConfig
        String jobBenchmarkName = explicitName as String
        String presetReference = null

        if (jobConfigFilePath) {
            fovusJobConfig = FovusJobConfigBuilder.fromJsonFile(jobConfigFilePath as String)
            // With a job config file, `job create` itself reads the preset and puts the file on top of it.
            jobBenchmarkName = reference.toString()
        } else if (reference.preset) {
            final presetConfig = jobClient.getPresetJobConfig(reference.benchmark, reference.preset)
            fovusJobConfig = FovusJobConfigBuilder.fromJsonString(presetConfig)
            jobBenchmarkName = reference.benchmark
            presetReference = reference.qualifiedWith(FovusJobConfigBuilder.scopedPresetOf(presetConfig))
        } else {
            def defaultConfigFromBenchmarkName = jobClient.getDefaultJobConfig(explicitName as String, pipelineId, processName)

            if (isUnnamed(explicitName) && isEmptyConfig(defaultConfigFromBenchmarkName)) {
                throw new Error(missingBenchmarkMessage([processName]))
            }

            if (!defaultConfigFromBenchmarkName || isEmptyConfig(defaultConfigFromBenchmarkName)) {
                throw new Error("[Fovus] No default job config found")
            }
            fovusJobConfig = FovusJobConfigBuilder.fromJsonString(defaultConfigFromBenchmarkName)
        }

        this.task = task
        this.environment = createEnvironment(fovusJobConfig)
        def jobConstraints = createJobConstraints(fovusJobConfig, jobBenchmarkName, presetReference)
        def taskConstraints = createTaskConstraints(fovusJobConfig)
        this.objective = createObjective(fovusJobConfig)
        this.constraints = new Constraints(jobConstraints: jobConstraints, taskConstraints: taskConstraints)
        this.workload = createWorkload(fovusJobConfig)
        this.isSearchOutputKeywordsEnabled = createIsSearchOutputKeywordsEnabled(fovusJobConfig)
        this.keywordSearchInput = createKeywordSearchInput(fovusJobConfig)
        this.storageConnectors = createStorageConnectors(fovusJobConfig)
        this.jobName = normalizeJobName(task.name)

    }

    @PackageScope
    static Object explicitBenchmarkName(Map<String, Object> extension, TaskConfig config) {
        if (!isBlank(extension?.benchmark)) return extension.benchmark
        if (!isBlank(extension?.benchmarkingProfileName)) return extension.benchmarkingProfileName
        return config.get('benchmarkingProfileName')
    }

    /**
     * The benchmark a process names, in its settings or else in its job config file, and the preset it asks for.
     *
     * @throws IllegalArgumentException for a preset that cannot be used, naming the process
     */
    static BenchmarkReference benchmarkReference(Map<String, Object> extension, TaskConfig config, String processName) {
        final jobConfigFile = extension?.jobConfigFile ?: config.get('jobConfigFile')
        final explicitName = explicitBenchmarkName(extension, config)
        final name = explicitName == null && jobConfigFile
                ? FovusJobConfigBuilder.benchmarkOfJobConfigFile(jobConfigFile as String)
                : explicitName
        final preset = extension?.preset
        return BenchmarkReference.of(!isBlank(preset) && isUnnamed(name) ? null : name, preset, 'ext', " (process ${processName})")
    }

    /** Whether the process itself names the benchmark of its jobs, in its settings or in its job config file. */
    static boolean namesBenchmark(Map<String, Object> extension, TaskConfig config) {
        if (!isUnnamed(explicitBenchmarkName(extension, config))) return true
        final jobConfigFile = extension?.jobConfigFile ?: config.get('jobConfigFile')
        return jobConfigFile && !isUnnamed(FovusJobConfigBuilder.benchmarkOfJobConfigFile(jobConfigFile as String))
    }

    static String missingBenchmarkMessage(Collection<String> processNames) {
        return "[FOVUS] No benchmark is set for ${processNames.join(', ')}. Set `fovus.benchmark` for the whole pipeline, " +
               "for example `fovus.benchmark = 'default/nextflow'`, or `ext.benchmark` for each of these processes."
    }

    /** Fovus answers with an empty config when neither the process nor its pipeline has a benchmark. */
    static boolean isEmptyConfig(String defaultConfig) {
        return defaultConfig?.trim() == '{}'
    }

    private static boolean isUnnamed(Object benchmarkName) {
        return isBlank(benchmarkName) || benchmarkName.toString().trim() == UNNAMED_BENCHMARK
    }

    private static boolean isBlank(Object benchmarkName) {
        return benchmarkName == null || (benchmarkName instanceof CharSequence && benchmarkName.toString().isBlank())
    }

    private Environment createEnvironment(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>;

        def isContainerizedWorkload = (extension?.container != null) ||
                                      (fovusJobConfig.getEnvironment() != null &&
                                       fovusJobConfig.getEnvironment() instanceof ContainerizedEnvironment) ||
                                      task.containerConfig.enabled
        if (isContainerizedWorkload) {
            // Create a new Containerized object, using extension values if not null
            def existingContainerizedEnv = fovusJobConfig.getEnvironment() as ContainerizedEnvironment
            def container, version, imagePath

            // Parse and get the container type
            if (extension?.container != null) {
                container = extension.container
            } else if (existingContainerizedEnv != null && existingContainerizedEnv.containerized.container != null) {
                container = existingContainerizedEnv.containerized.container
            } else if (task.containerConfig.engine == "apptainer") {
                container = "Apptainer"
            } else {
                container = "Docker"
            }

            // Parse and get the container version
            if (extension?.version != null) {
                version = extension.version
            } else if (existingContainerizedEnv != null && existingContainerizedEnv.containerized.version != null) {
                version = existingContainerizedEnv.containerized.version
            } else {
                version = "20.10.18"
            }

            // Parse and get the container image path
            if (extension?.imagePath != null) {
                imagePath = extension.imagePath
            } else if (existingContainerizedEnv != null && existingContainerizedEnv.containerized.imagePath != null) {
                imagePath = existingContainerizedEnv.containerized.imagePath
            } else {
                imagePath = task.container ?: ""
            }

            def containerized = new Containerized(
                    container: container,
                    version: version,
                    imagePath: imagePath
            )
            return new ContainerizedEnvironment(containerized: containerized)
        } else {
            // TODO: Add support for adding monolithic software
        }

    }

    private JobConstraints createJobConstraints(FovusJobConfig fovusJobConfig, String benchmarkName, String presetReference) {
        def extension = task.config.get('ext') as Map<String, Object>;
        def defaultJobConstraints = fovusJobConfig.getConstraints().jobConstraints;
        def cpuArchitectures = defaultJobConstraints.supportedCpuArchitectures;

        if (extension?.supportedCpuArchitectures != null && extension?.supportedCpuArchitectures instanceof List &&
            (extension?.supportedCpuArchitectures as List<String>).size() > 0) {
            cpuArchitectures = extension.supportedCpuArchitectures as List<String>;
        }

        // Validate the supported cpu architectures to only allow x86-64 or arm-64
        if (!(cpuArchitectures.contains("x86-64") || cpuArchitectures.contains("arm-64"))) {
            throw new Error("[Fovus] Supported cpu architectures must be either x86-64 or arm-64 or both")
        }

        return new JobConstraints(
                benchmarkingProfileName: benchmarkName,
                qualifiedReference: presetReference,
                computingDevice: (extension?.computingDevice != null)
                        ? extension.computingDevice
                        : defaultJobConstraints.computingDevice,
                allowPreemptible: (extension?.allowPreemptible != null)
                        ? extension.allowPreemptible
                        : defaultJobConstraints.allowPreemptible,
                enableHyperthreading: (extension?.enableHyperthreading != null)
                        ? extension.enableHyperthreading
                        : defaultJobConstraints.enableHyperthreading,
                isHybridStrategyAllowed: (extension?.isHybridStrategyAllowed != null)
                        ? extension.isHybridStrategyAllowed
                        : defaultJobConstraints.isHybridStrategyAllowed,
                isMultiRegionScalingAllowed: (extension?.isMultiRegionScalingAllowed != null)
                        ? extension.isMultiRegionScalingAllowed
                        : defaultJobConstraints.isMultiRegionScalingAllowed,
                supportedCpuArchitectures: cpuArchitectures,
                isResumableWorkload: (extension?.isResumableWorkload != null)
                        ? extension.isResumableWorkload
                        : defaultJobConstraints.isResumableWorkload,
                isSubjectToLicenseAvailability: (extension?.isSubjectToLicenseAvailability != null)
                        ? extension.isSubjectToLicenseAvailability
                        : defaultJobConstraints.isSubjectToLicenseAvailability,
                isMemoryAutoRetryEnabled: (extension?.isMemoryAutoRetryEnabled !== null)
                        ? extension.isMemoryAutoRetryEnabled
                        : defaultJobConstraints.isMemoryAutoRetryEnabled,
                isMemoryCheckpointingEnabled: (extension?.isMemoryCheckpointingEnabled !== null)
                        ? extension.isMemoryCheckpointingEnabled
                        : defaultJobConstraints.isMemoryCheckpointingEnabled,
                allowedRegionList: resolveAllowedRegionList(extension?.allowedRegionList, defaultJobConstraints.allowedRegionList)
        )
    }

    private TaskConstraints createTaskConstraints(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>;
        final nfStorage = task.config.getDisk()?.toGiga()?.toInteger()

        def defaultTaskConstraints = fovusJobConfig.constraints.getTaskConstraints();
        return new TaskConstraints(
                minvCpu: (extension?.minvCpu != null) ? extension.minvCpu as Integer : defaultTaskConstraints.minvCpu,
                maxvCpu: (extension?.maxvCpu != null) ? extension.maxvCpu as Integer : defaultTaskConstraints.maxvCpu,
                minvCpuMemGiB: (extension?.minvCpuMemGiB != null) ? extension.minvCpuMemGiB as Integer : defaultTaskConstraints.minvCpuMemGiB,
                minGpu: (extension?.minGpu != null) ? extension.minGpu as Integer : defaultTaskConstraints.minGpu,
                maxGpu: (extension?.maxGpu != null) ? extension.maxGpu as Integer : defaultTaskConstraints.maxGpu,
                minGpuMemGiB: (extension?.minGpuMemGiB != null) ? extension.minGpuMemGiB as Integer : defaultTaskConstraints.minGpuMemGiB,
                storageGiB: (extension?.storageGiB != null) ? extension.storageGiB as Integer : (nfStorage ?: defaultTaskConstraints.storageGiB),
                walltimeHours: (extension?.walltimeHours != null) ? extension.walltimeHours as Integer : defaultTaskConstraints.walltimeHours,
                isSingleThreadedTask: (extension?.isSingleThreadedTask != null) ? extension.isSingleThreadedTask : defaultTaskConstraints.isSingleThreadedTask,
                scalableParallelism: (extension?.scalableParallelism != null) ? extension.scalableParallelism : defaultTaskConstraints.scalableParallelism,
                parallelismOptimization: (extension?.parallelismOptimization != null) ? extension.parallelismOptimization : defaultTaskConstraints.parallelismOptimization
        )
    }

    private Objective createObjective(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>
        // The default config of a pipeline's process benchmark can come without an objective
        def defaultObjective = fovusJobConfig.objective ?: new Objective()
        return new Objective(
                timeToCostPriorityRatio: (extension?.timeToCostPriorityRatio != null)
                        ? extension.timeToCostPriorityRatio
                        : defaultObjective.timeToCostPriorityRatio
        )
    }

    private Workload createWorkload(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>
        def defaultWorkload = fovusJobConfig.workload;

        def remoteInputsForAllTasks = defaultWorkload.remoteInputsForAllTasks
        def parallelismConfigFiles = defaultWorkload.parallelismConfigFiles

        def outputFileOption = (extension?.outputFileOption != null)
                ? extension.outputFileOption
                : defaultWorkload.outputFileOption

        if (outputFileOption != 'include') {
            log.warn '[FOVUS] Only "include" is supported for outputFileOption'
            outputFileOption = "include"
        }

        // Use Nextflow output file names by default.
        def outputFileList = [] as List<String>
        task.outputFilesNames.each { fileName ->
            final normalizedPatterns = FovusUtil.normalizeGlobPath(fileName)
            normalizedPatterns.each { pattern ->
                if (!pattern.endsWith("*")) {
                    outputFileList.add(pattern + "*")
                } else {
                    outputFileList.add(pattern)
                }
            }

        }
        outputFileList.add(".command.*")
        outputFileList.add(task.CMD_EXIT)

        if (extension?.remoteInputsForAllTasks != null && extension.remoteInputsForAllTasks instanceof List) {
            remoteInputsForAllTasks = extension.remoteInputsForAllTasks as List<String>;
        }
        if (extension?.parallelismConfigFiles != null && extension.parallelismConfigFiles instanceof List) {
            parallelismConfigFiles = extension.parallelismConfigFiles as List<String>;
        }
        if (extension?.outputFileList != null && extension.outputFileList instanceof List && (extension.
                outputFileList as List).size() > 0) {
            outputFileList.addAll(extension.outputFileList as List<String>);
        }

        // Get the script file and run it
        final runCommand = "./${TaskRun.CMD_RUN}"

        return new Workload(
                runCommand: runCommand,
                remoteInputsForAllTasks: remoteInputsForAllTasks,
                parallelismConfigFiles: parallelismConfigFiles,
                outputFileOption: outputFileOption,
                outputFileList: outputFileList.unique()
        )
    }

    private boolean createIsSearchOutputKeywordsEnabled(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>
        if (extension?.isSearchOutputKeywordsEnabled != null) {
            if (extension.isSearchOutputKeywordsEnabled instanceof Boolean) {
                return extension.isSearchOutputKeywordsEnabled as boolean
            }
            log.warn "[FOVUS] Ignoring ext.isSearchOutputKeywordsEnabled because it is not a boolean"
        }

        return fovusJobConfig?.isSearchOutputKeywordsEnabled ?: false
    }

    private KeywordSearchInput createKeywordSearchInput(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>
        def defaultKeywordSearchInput = fovusJobConfig.keywordSearchInput
        List<String> keywords = defaultKeywordSearchInput?.keywords ?: []
        List<String> targetOutputFiles = defaultKeywordSearchInput?.targetOutputFiles ?: []
        boolean isRetryIfMatchedEnabled = defaultKeywordSearchInput?.isRetryIfMatchedEnabled ?: false
        boolean hasKeywordSearchConfig = defaultKeywordSearchInput != null
        String retryType = defaultKeywordSearchInput?.retryType ?: "GENERAL"
        boolean isMaxRetryAttemptsProvided = defaultKeywordSearchInput?.maxRetryAttempts != null
        Integer maxRetryAttempts = defaultKeywordSearchInput?.maxRetryAttempts ?: 15

        if (!isMaxRetryAttemptsProvided && "OUT_OF_MEMORY".equalsIgnoreCase(retryType)) {
            maxRetryAttempts = 3 // Default max retry attempts for OUT_OF_MEMORY retry type
        }

        if (extension?.keywordSearchInput != null) {
            if (!(extension.keywordSearchInput instanceof Map)) {
                log.warn "[FOVUS] Ignoring ext.keywordSearchInput because it is not a map"
            } else {
                hasKeywordSearchConfig = true
                def keywordSearchInput = extension.keywordSearchInput as Map<String, Object>
                if (keywordSearchInput.containsKey('keywords')) {
                    if (keywordSearchInput.keywords instanceof List) {
                        keywords = keywordSearchInput.keywords as List<String>
                    } else {
                        log.warn "[FOVUS] Ignoring ext.keywordSearchInput.keywords because it is not a list"
                    }
                }

                if (keywordSearchInput.containsKey('targetOutputFiles')) {
                    if (keywordSearchInput.targetOutputFiles instanceof List) {
                        targetOutputFiles = keywordSearchInput.targetOutputFiles as List<String>
                    } else {
                        log.warn "[FOVUS] Ignoring ext.keywordSearchInput.targetOutputFiles because it is not a list"
                    }
                }

                if (keywordSearchInput.containsKey('isRetryIfMatchedEnabled')) {
                    if (keywordSearchInput.isRetryIfMatchedEnabled instanceof Boolean) {
                        isRetryIfMatchedEnabled = keywordSearchInput.isRetryIfMatchedEnabled as boolean
                    } else {
                        log.warn "[FOVUS] Ignoring ext.keywordSearchInput.isRetryIfMatchedEnabled because it is not a boolean"
                    }
                }

                if (keywordSearchInput.containsKey('maxRetryAttempts')) {
                    if (keywordSearchInput.maxRetryAttempts instanceof Number) {
                        isMaxRetryAttemptsProvided = true
                        maxRetryAttempts = (keywordSearchInput.maxRetryAttempts as Number).intValue()
                    } else {
                        log.warn "[FOVUS] Ignoring ext.keywordSearchInput.maxRetryAttempts because it is not a number"
                    }
                }

                if (keywordSearchInput.containsKey('retryType')) {
                    if (keywordSearchInput.retryType instanceof String) {
                        retryType = keywordSearchInput.retryType as String
                    } else {
                        log.warn "[FOVUS] Ignoring ext.keywordSearchInput.retryType because it is not a string"
                    }
                }
            }
        }

        if (!hasKeywordSearchConfig) {
            return null
        }

        return new KeywordSearchInput(
                keywords: keywords,
                targetOutputFiles: targetOutputFiles,
                isRetryIfMatchedEnabled: isRetryIfMatchedEnabled,
                maxRetryAttempts: maxRetryAttempts,
                retryType: retryType
        )
    }


    private List<String> createStorageConnectors(FovusJobConfig fovusJobConfig) {
        def extension = task.config.get('ext') as Map<String, Object>
        return resolveStorageConnectors(extension?.storageConnectors, fovusJobConfig?.storageConnectors)
    }

    /**
     * Resolve the storage connectors of a job.
     *
     * The attribute is optional at every level: when it is absent or null everywhere the job is
     * created with an empty list, exactly as it was before the attribute existed.
     *
     * Only the shape of each name is checked here. Whether a connector exists, and whether the
     * caller is entitled to it, is decided server side at submission time - entitlement can change
     * between a local check and the submission, so it is deliberately never cached or pre-resolved.
     *
     * @param extensionValue the value of {@code ext.storageConnectors} on the process, if any
     * @param defaultConnectors the connectors from the job config file or the benchmarking profile
     * @return the connector names, never null
     */
    static List<String> resolveStorageConnectors(Object extensionValue, List<String> defaultConnectors) {
        List connectors = defaultConnectors

        if (extensionValue != null) {
            if (extensionValue instanceof List) {
                connectors = extensionValue as List
            } else {
                log.warn "[FOVUS] Ignoring ext.storageConnectors because it is not a list"
            }
        }

        if (connectors == null) {
            return [] as List<String>
        }

        return validateStorageConnectors(connectors).unique()
    }

    /**
     * Region names are not checked here; the CLI checks them against the cost center. A value that
     * is set but unusable fails the job rather than letting it run in every region.
     */
    static List<String> resolveAllowedRegionList(Object extensionValue, List<String> defaultList) {
        if (extensionValue == null) {
            return defaultList
        }
        if (!(extensionValue instanceof List) || (extensionValue as List).any { !(it instanceof CharSequence) }) {
            throw new Error("[Fovus] ext.allowedRegionList must be a list of region name strings")
        }
        if ((extensionValue as List).isEmpty()) {
            return defaultList
        }
        return (extensionValue as List).collect { it.toString() } as List<String>
    }

    /**
     * Check the name shape of every storage connector and fail fast on the first offending entry.
     */
    protected static List<String> validateStorageConnectors(List connectors) {
        def validated = [] as List<String>

        for (def connector : connectors) {
            if (!(connector instanceof CharSequence) || !STORAGE_CONNECTOR_NAME.matcher(connector as CharSequence).matches()) {
                throw new Error("[Fovus] Invalid storage connector name: '${connector}'. " +
                        "A storage connector name may only contain letters, digits and hyphens (^[a-zA-Z0-9-]+\$).")
            }
            validated.add(connector.toString())
        }

        return validated
    }

    /**
     * Save the job config to a JSON file and return the file path.
     */
    String toJson(Path jobConfigFile) {
        // Write the job config to a file
        def jsonGenerator = new JsonGenerator.Options().excludeNulls().build()
        def jsonString = JsonOutput.prettyPrint(jsonGenerator.toJson(this))
        Files.write(jobConfigFile, jsonString.bytes)

        log.debug "[FOVUS] Job config file for ${task.name} saved to ${jobConfigFile.toString()}"

        return jobConfigFile.toString()
    }
    /**
     * Remove invalid characters from a job name string
     *
     * @param name A job name containing possible invalid character
     * @return A job name without invalid characters
     */
    protected String normalizeJobName(String name) {
        def result = name.replaceAll(' ','_').replaceAll(':', '-').replaceAll(/[^a-zA-Z0-9_-]/,'')
        result.size()>128 ? result.substring(0,128) : result
    }

}

interface Environment {}

@Canonical
@MapConstructor
class ContainerizedEnvironment implements Environment {
    Containerized containerized
}

@Canonical
@MapConstructor
class MonolithicEnvironment implements Environment {
    List<MonolithicSoftware> monolithicList = []
}

@Canonical
@MapConstructor
class Containerized {
    String container = "Docker"
    String version = "20.10.8"
    String imagePath = ""
}

@Canonical
@MapConstructor
class MonolithicSoftware {
    // Required fields
    String softwareName
    String vendorName
    String softwareVersion
    String licenseFeature

    // Optional fields
    String licenseAddress
    String licenseName
    String licenseConsumptionProfileName
    String licenseId
    int licenseCountPerTask
}

@Canonical
@MapConstructor
class Constraints {
    JobConstraints jobConstraints
    TaskConstraints taskConstraints
}

@Canonical
@MapConstructor
class JobConstraints {
    String computingDevice = "cpu"
    String benchmarkingProfileName
    /** The preset the job started from, which Fovus records on the job; null when none was asked for. */
    String qualifiedReference
    List<String> supportedCpuArchitectures = ["x86-64", "arm-64"]
    boolean isHybridStrategyAllowed = false
    boolean isMultiRegionScalingAllowed = false
    boolean enableHyperthreading = false
    boolean allowPreemptible = false
    boolean isResumableWorkload = false
    boolean isSubjectToLicenseAvailability = false
    boolean isMemoryAutoRetryEnabled = false
    boolean isMemoryCheckpointingEnabled = false
    List<String> allowedRegionList
}

@Canonical
@MapConstructor
class TaskConstraints {
    int minvCpu = 1
    int maxvCpu = 192
    int minvCpuMemGiB = 1
    int minGpu = 0
    int maxGpu = 0
    int minGpuMemGiB = 0
    int storageGiB = 100
    int walltimeHours = 3
    boolean isSingleThreadedTask = false
    boolean scalableParallelism = false
    boolean parallelismOptimization = false

    /**
     * Override the configurations based on whether GPU is used and hyperthreading is enabled
     */
    TaskConstraints overrideCpuConstraints(Boolean isHyperthreadingEnabled) {
        def requiredMinCpu = minGpu > 0 ? 2 : 1
        if (isHyperthreadingEnabled) {
            requiredMinCpu = requiredMinCpu * 2
        }

        if (minvCpu >= requiredMinCpu) return this;

        minvCpu = requiredMinCpu
        if (maxvCpu < requiredMinCpu) {
            maxvCpu = requiredMinCpu
        }

        return this
    }
}

@Canonical
@MapConstructor
class Objective {
    String timeToCostPriorityRatio = "0.5/0.5"
}

@Canonical
@MapConstructor
class Workload {
    List<String> remoteInputsForAllTasks = []
    List<String> parallelismConfigFiles = []
    String runCommand
    String outputFileOption = "include"
    List<String> outputFileList = ["*"]
}

@Canonical
@MapConstructor
class KeywordSearchInput {
    List<String> keywords = []
    List<String> targetOutputFiles = []
    boolean isRetryIfMatchedEnabled = false
    int maxRetryAttempts = 0
    String retryType = "GENERAL"
}

