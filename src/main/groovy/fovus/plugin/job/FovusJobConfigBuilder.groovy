package fovus.plugin.job

import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.databind.node.ObjectNode
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.ObjectMapper

@CompileStatic
class FovusJobConfigBuilder {
    static FovusJobConfig fromJsonString(String jsonData) {

        def mapper = new ObjectMapper()
        SimpleModule module = new SimpleModule()
        module.addDeserializer(Environment, new EnvironmentDeserializer())
        mapper.registerModule(module)

        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
        // The CLI prints an unset keywordSearchInput, which is an object, as an empty list.
        mapper.configure(DeserializationFeature.ACCEPT_EMPTY_ARRAY_AS_NULL_OBJECT, true)
        def defaultJobConfig = mapper.readValue(jsonData, FovusJobConfig)

        def json = new JsonSlurper().parseText(jsonData)
        if (json instanceof Map) {
            def envData = json.environment
            if (envData instanceof Map && envData?.containerized) {
                def containerData = envData.containerized
                if (containerData instanceof Map) {
                    def containerized = new Containerized(
                            container: containerData.container,
                            imagePath: containerData.imagePath,
                            version: containerData.version
                    )

                    def environment = new ContainerizedEnvironment(containerized: containerized)
                    defaultJobConfig.environment = environment
                }

            } else if (envData instanceof Map && envData?.monolithicList) {
                // TODO: Create monolithic environment object and set in config
            }
        }

        return defaultJobConfig

    }

    static FovusJobConfig fromJsonFile(String path) {
        String jsonData = new File(path).getText()
        return fromJsonString(jsonData)
    }

    /** The preset, with its scope marker, that `fovus benchmark preset print` names after the benchmark. */
    @PackageScope
    static String scopedPresetOf(String presetConfig) {
        final reference = (new JsonSlurper().parseText(presetConfig) as Map).benchmark as String
        return reference.substring(reference.indexOf(':') + 1)
    }

    @PackageScope
    static String benchmarkOfJobConfigFile(String path) {
        def json = new JsonSlurper().parse(new File(path)) as Map
        def constraints = json?.constraints as Map
        def jobConstraints = constraints?.jobConstraints as Map
        def constraintsBenchmark = jobConstraints?.benchmarkingProfileName
        return (constraintsBenchmark != null ? constraintsBenchmark : json?.benchmark) as String
    }
}

class EnvironmentDeserializer extends JsonDeserializer<Environment> {
    @Override
    Environment deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
        def mapper = (ObjectMapper) p.codec
        ObjectNode node = p.codec.readTree(p)

        if (node.has("monolithicList")) {
            return mapper.treeToValue(node, MonolithicEnvironment)
        } else if (node.has("containerized")) {
            return mapper.treeToValue(node, ContainerizedEnvironment)
        }

        return null // fallback
    }
}

/**
 * Read `storageConnectors` entries with their JSON types intact.
 *
 * Binding straight to a {@code List<String>} lets Jackson coerce a non-string scalar - `42` becomes
 * `"42"` - and the coerced name then passes the name-shape check and reaches the server. Reading
 * the entries untyped keeps their original type, so a malformed entry fails locally with the same
 * error the process-level attribute produces.
 */
class StorageConnectorsDeserializer extends JsonDeserializer<List<String>> {
    @Override
    List<String> deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
        final entries = p.codec.readValue(p, List) as List
        return FovusJobConfig.validateStorageConnectors(entries)
    }
}
