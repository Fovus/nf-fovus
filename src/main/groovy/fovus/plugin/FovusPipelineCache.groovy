package fovus.plugin

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.core.type.TypeReference
import fovus.plugin.pipeline.FovusPipeline
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.util.FovusEnvironment
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j

import java.util.concurrent.ConcurrentHashMap

@Slf4j
class FovusPipelineCache {
    private static final String LEGACY_PIPELINE_CACHE_FILE_PATH = "./work/.nextflow/fovus/pipeline_cache.json"
    private static final String PIPELINE_CACHE_FILE_PATH = ".fovus/pipeline_cache.json"

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()

    private static final String DEFAULT_PIPELINE_BENCHMARK = 'default/nextflow'
    private static final String DEFAULT_PRESET = 'default'

    // Fovus may report an applied benchmark under another spelling, such as an alias, so the
    // second lookup in a run cannot rely on `pipeline get` to see that the update already ran.
    private static final ConcurrentHashMap<String, String> APPLIED_BENCHMARK_BY_PIPELINE_ID = new ConcurrentHashMap<>()
    private static final Set<String> PRESET_CHECKED_PIPELINE_IDS = ConcurrentHashMap.newKeySet()
    private static final Set<String> HOSTED_CHECKED_PIPELINE_IDS = ConcurrentHashMap.newKeySet()

    static String getOrCreatePipelineId(FovusPipelineClient pipelineClient,
                                        FovusConfig fovusConfig,
                                        String pipelineName) {
        return getOrCreatePipelineId(pipelineClient, fovusConfig, pipelineName, null)
    }

    static String getOrCreatePipelineId(FovusPipelineClient pipelineClient,
                                        FovusConfig fovusConfig,
                                        String pipelineName,
                                        String runCommand) {
        FovusCliVersion.requireMinimum(pipelineClient, fovusConfig)

        final pipelineIdFromEnv = FovusEnvironment.getPipelineId()

        log.trace("[FOVUS] WORKFLOW_HOST: ${FovusEnvironment.getWorkflowHost()}")
        log.trace("[FOVUS] PIPELINE_ID: ${pipelineIdFromEnv}")
        // In REMOTE workflow mode, prefer an explicit pipeline ID from env over local cache/creation.
        if (FovusEnvironment.isHostedMode() && pipelineIdFromEnv) {
            log.trace("[FOVUS] Using PIPELINE_ID from environment for REMOTE workflow host: ${pipelineIdFromEnv}")
            pipelineClient.setPipeline(pipelineName, pipelineIdFromEnv)
            warnIfHostedRunDiffersFromConfig(pipelineClient, fovusConfig, pipelineIdFromEnv)
            // Keep cache aligned so later lookups in the same workspace resolve to the same pipeline.
            updatePipelineCache(pipelineName, pipelineIdFromEnv)
            return pipelineIdFromEnv
        }
        if (FovusEnvironment.isHostedMode() && !pipelineIdFromEnv) {
            log.trace("[FOVUS] WORKFLOW_HOST is REMOTE but PIPELINE_ID is not set; falling back to cache/create flow")
        }

        def existingPipelineId = getPipelineId(pipelineName)
        if (existingPipelineId) {
            final existingPipeline = pipelineClient.getPipeline(fovusConfig, existingPipelineId)
            final existingPipelineStatus = existingPipeline.status.toString()

            if (existingPipelineStatus in ["CREATED", "COMPLETED", "RUNNING", "FAILED"]) {
                final isUpdated = applyConfiguredBenchmark(pipelineClient, fovusConfig, pipelineName, existingPipelineId, existingPipeline)
                warnIfPresetDiffers(pipelineClient, fovusConfig, existingPipelineId, existingPipeline, isUpdated)
                pipelineClient.setPipeline(pipelineName, existingPipelineId)
                return existingPipelineId
            }
        }

        def newPipelineId = pipelineClient.createPipeline(fovusConfig, pipelineName, runCommand)
        updatePipelineCache(pipelineName, newPipelineId)
        return newPipelineId
    }

    /**
     * A hosted run always uses the benchmark and preset its pipeline was created with. The config may name others, so
     * that the same file also works on the user's own computer, but the user has to know that they are not used.
     */
    private static void warnIfHostedRunDiffersFromConfig(FovusPipelineClient pipelineClient,
                                                         FovusConfig fovusConfig,
                                                         String pipelineId) {
        final configured = fovusConfig.getBenchmark()
        if (!configured || !HOSTED_CHECKED_PIPELINE_IDS.add(pipelineId)) return

        final FovusPipeline pipeline
        try {
            pipeline = readHostedPipeline(pipelineClient, fovusConfig, pipelineId)
        } catch (Exception e) {
            log.debug("[FOVUS] Cannot compare the benchmark of the config with pipeline ${pipelineId}: ${e.message}")
            return
        }

        if (!isSameBenchmark(configured, pipeline) && !isOldNameOfBenchmark(pipelineClient, fovusConfig, configured, pipeline)) {
            log.warn "[FOVUS] The workflow manager config names the benchmark ${configured}. This pipeline runs from " +
                     "${nameToShow(pipeline.describeBenchmark(), configured)} instead, the benchmark set when the pipeline was created."
            return
        }

        final preset = fovusConfig.getPreset()
        final pipelinePreset = pipeline.getPreset()
        if (!preset || !pipelinePreset || isSamePreset(preset, pipelinePreset)) return
        log.warn "[FOVUS] The workflow manager config names the preset ${preset}. This pipeline runs with " +
                 "${nameToShow(pipelinePreset, preset)} instead, the preset set when the pipeline was created."
    }

    private static FovusPipeline readHostedPipeline(FovusPipelineClient pipelineClient,
                                                    FovusConfig fovusConfig,
                                                    String pipelineId) {
        final pipeline = pipelineClient.getPipeline(fovusConfig, pipelineId)
        return hasBenchmark(pipeline) ? pipeline
                : new FovusPipeline(pipeline.getName(), pipelineId, pipeline.getStatus(), DEFAULT_PIPELINE_BENCHMARK,
                                    "${DEFAULT_PIPELINE_BENCHMARK}:${DEFAULT_PRESET}")
    }

    private static boolean isOldNameOfBenchmark(FovusPipelineClient pipelineClient,
                                                FovusConfig fovusConfig,
                                                String configured,
                                                FovusPipeline pipeline) {
        final benchmarkId = pipeline.getBenchmarkId()
        return benchmarkId && pipelineClient.findBenchmarkId(fovusConfig, configured) == benchmarkId
    }

    /** The name without its scope marker, unless the marker is all that tells it from the configured name. */
    private static String nameToShow(String reference, String configured) {
        return scopeAndName(reference).name == scopeAndName(configured).name ? reference
                : reference.replaceFirst('^@[^/]+/', '')
    }

    @PackageScope
    static String benchmarkToApply(FovusPipeline pipeline, String configured) {
        final pipelineHasBenchmark = hasBenchmark(pipeline)
        if (!configured && !pipelineHasBenchmark) {
            return null
        }
        final target = configured ?: DEFAULT_PIPELINE_BENCHMARK
        if (!pipelineHasBenchmark) {
            return target
        }
        // Fovus reports default/nextflow for a pipeline that never named a benchmark too, but gives its processes
        // no benchmark until the pipeline names one. Naming it again changes nothing.
        final isDefaultNamed = configured && scopeAndName(configured)?.name == DEFAULT_PIPELINE_BENCHMARK
        return isSameBenchmark(target, pipeline) && !isDefaultNamed ? null : target
    }

    // Fovus keeps a pipeline's preset when only the preset changes, so presets are not compared. A scope
    // is compared only when both sides name one.
    private static boolean isSameBenchmark(String configured, FovusPipeline pipeline) {
        final wanted = scopeAndName(configured)
        final reported = scopeAndName(pipeline.benchmarkReference)
        final namesMatch = wanted.name == toComparable(pipeline.benchmarkName) || wanted.name == reported?.name
        return namesMatch && (!wanted.scope || !reported?.scope || wanted.scope == reported.scope)
    }

    private static boolean isSamePreset(String configured, String current) {
        final wanted = scopeAndName(configured)
        final reported = scopeAndName(current)
        return wanted.name == reported?.name && (!wanted.scope || !reported.scope || wanted.scope == reported.scope)
    }

    // `[@fovus/|@workspace/]<benchmark>[:<preset>]`, lowercased
    private static Map<String, String> scopeAndName(String reference) {
        final benchmark = toComparable(FovusPipeline.withoutPreset(reference))
        if (!benchmark) {
            return null
        }
        final slash = benchmark.indexOf('/')
        if (benchmark.startsWith('@') && slash > 0) {
            return [scope: benchmark.substring(0, slash), name: benchmark.substring(slash + 1)]
        }
        return [scope: null, name: benchmark]
    }

    private static boolean hasBenchmark(FovusPipeline pipeline) {
        return pipeline.benchmarkName || pipeline.benchmarkReference
    }

    private static String toComparable(String benchmark) {
        return benchmark?.trim()?.toLowerCase()
    }

    /** An update of a pipeline's benchmark takes no preset, so the preset of an existing pipeline cannot be changed. */
    private static void warnIfPresetDiffers(FovusPipelineClient pipelineClient,
                                            FovusConfig fovusConfig,
                                            String pipelineId,
                                            FovusPipeline pipeline,
                                            boolean isBenchmarkUpdated) {
        final configured = fovusConfig.getPreset()
        if (!configured || !PRESET_CHECKED_PIPELINE_IDS.add(pipelineId)) {
            return
        }
        final current = (isBenchmarkUpdated ? pipelineClient.getPipeline(fovusConfig, pipelineId) : pipeline).getPreset()
        if (isSamePreset(configured, current)) {
            return
        }
        log.warn "[FOVUS] Pipeline ${pipeline.getName()} keeps the preset ${current ?: 'none'}: Fovus cannot change the preset " +
                 "of an existing pipeline. To use `fovus.preset` ${configured}, set fovus.pipelineName to a new name."
    }

    /** @return whether an update was sent */
    private static boolean applyConfiguredBenchmark(FovusPipelineClient pipelineClient,
                                                    FovusConfig fovusConfig,
                                                    String pipelineName,
                                                    String pipelineId,
                                                    FovusPipeline pipeline) {
        final target = benchmarkToApply(pipeline, fovusConfig.getBenchmark())
        if (!target || APPLIED_BENCHMARK_BY_PIPELINE_ID.get(pipelineId) == target) {
            return false
        }
        final oldBenchmark = pipeline.describeBenchmark()
        final isChange = !isSameBenchmark(target, pipeline)
        // With no old benchmark, describeBenchmark() gives `none`, which is not a benchmark the update accepts.
        final keepOldBenchmarkAdvice = !isChange ? ''
                : hasBenchmark(pipeline) ? ", or set fovus.benchmark to ${oldBenchmark}" : ', or remove fovus.benchmark'
        try {
            pipelineClient.updatePipelineBenchmark(fovusConfig, pipelineId, target)
        } catch (Exception e) {
            throw new RuntimeException("[FOVUS] Cannot change the benchmark of pipeline ${pipelineName} (${pipelineId}) " +
                    "from ${oldBenchmark} to ${target}: ${e.message?.trim()}. To run anyway, set fovus.pipelineName " +
                    "to a new name${keepOldBenchmarkAdvice}.", e)
        }
        APPLIED_BENCHMARK_BY_PIPELINE_ID.put(pipelineId, target)
        if (isChange) {
            log.info "[FOVUS] Pipeline ${pipelineName}: benchmark changed from ${oldBenchmark} to ${target}"
        }
        return true
    }

    @PackageScope
    static void resetForTest() {
        APPLIED_BENCHMARK_BY_PIPELINE_ID.clear()
        PRESET_CHECKED_PIPELINE_IDS.clear()
        HOSTED_CHECKED_PIPELINE_IDS.clear()
    }

    static void updatePipelineCache(String pipelineName, String pipelineId) {
        File cacheFile = new File(PIPELINE_CACHE_FILE_PATH)
        Map<String, String> pipelineCache = [:]

        if (cacheFile.exists()) {
            try {
                pipelineCache = OBJECT_MAPPER.readValue(cacheFile, new TypeReference<Map<String, String>>() {})
            } catch (IOException e) {
                log.error("Failed to read pipeline cache from ${PIPELINE_CACHE_FILE_PATH}", e)
            }
        } else {
            // Ensure parent directories exist
            cacheFile.parentFile?.mkdirs()
        }

        pipelineCache[pipelineName] = pipelineId

        try {
            OBJECT_MAPPER.writerWithDefaultPrettyPrinter()
                    .writeValue(cacheFile, pipelineCache)
        } catch (IOException e) {
            log.error("Failed to write pipeline cache to ${PIPELINE_CACHE_FILE_PATH}", e)
        }
    }

    static String getPipelineId(String pipelineName) {
        for (path in [PIPELINE_CACHE_FILE_PATH, LEGACY_PIPELINE_CACHE_FILE_PATH]) {
            File cacheFile = new File(path)
            if (!cacheFile.exists()) {
                continue
            }
            try {
                Map<String, String> pipelineCache = OBJECT_MAPPER.readValue(cacheFile, new TypeReference<Map<String, String>>() {})
                String pipelineId = pipelineCache[pipelineName]
                if (pipelineId) {
                    if (path == LEGACY_PIPELINE_CACHE_FILE_PATH) {
                        updatePipelineCache(pipelineName, pipelineId)
                    }
                    return pipelineId
                }
            } catch (IOException e) {
                log.error("Failed to read pipeline cache from ${path}", e)
            }
        }
        return null
    }
}
