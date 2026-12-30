package fovus.plugin

import fovus.plugin.pipeline.FovusPipelineClient
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j

import java.util.concurrent.ConcurrentHashMap
import java.util.regex.Matcher

/**
 * Stops a run whose Fovus CLI is older than the plugin needs. The CLI is asked once per
 * {@code cliPath} per JVM.
 */
@CompileStatic
@Slf4j
class FovusCliVersion {
    // The first release with pipeline benchmarks: pipeline create --json, --benchmark and --process
    static final String MINIMUM_CLI_VERSION = '2.0.78'

    private static final String UNREADABLE = ''

    private static final ConcurrentHashMap<String, String> VERSION_BY_CLI_PATH = new ConcurrentHashMap<>()

    static void requireMinimum(FovusPipelineClient client, FovusConfig config) {
        final cliPath = config.getCliPath()
        final version = VERSION_BY_CLI_PATH.computeIfAbsent(cliPath) { String path -> readVersion(client, config) }
        if (version != UNREADABLE && compareVersions(version, MINIMUM_CLI_VERSION) < 0) {
            throw new RuntimeException("[FOVUS] The Fovus CLI at '${cliPath}' is version ${version}, but the plugin " +
                    "needs ${MINIMUM_CLI_VERSION} or later. Upgrade it with: pip install --upgrade fovus")
        }
    }

    private static String readVersion(FovusPipelineClient client, FovusConfig config) {
        final Matcher matcher = (client.readCliVersion(config) ?: '') =~ /version\s+(\d+)\.(\d+)\.(\d+)/
        if (!matcher.find()) {
            log.warn "[FOVUS] Cannot read the Fovus CLI version from '${config.getCliPath()}'; skipping the minimum-version check"
            return UNREADABLE
        }
        return "${matcher.group(1)}.${matcher.group(2)}.${matcher.group(3)}"
    }

    private static int compareVersions(String left, String right) {
        final leftParts = left.split(/\./).collect { it as int }
        final rightParts = right.split(/\./).collect { it as int }
        for (int i = 0; i < 3; i++) {
            final difference = leftParts[i] <=> rightParts[i]
            if (difference != 0) {
                return difference
            }
        }
        return 0
    }

    @PackageScope
    static void resetForTest() {
        VERSION_BY_CLI_PATH.clear()
    }
}
