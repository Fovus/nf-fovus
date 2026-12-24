package fovus.plugin

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.core.type.TypeReference
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.util.FovusEnvironment
import groovy.util.logging.Slf4j

@Slf4j
class FovusPipelineCache {
    private static final String LEGACY_PIPELINE_CACHE_FILE_PATH = "./work/.nextflow/fovus/pipeline_cache.json"
    private static final String PIPELINE_CACHE_FILE_PATH = ".fovus/pipeline_cache.json"

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()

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
                pipelineClient.setPipeline(pipelineName, existingPipelineId)
                return existingPipelineId
            }
        }

        def newPipelineId = pipelineClient.createPipeline(fovusConfig, pipelineName, runCommand)
        updatePipelineCache(pipelineName, newPipelineId)
        return newPipelineId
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
