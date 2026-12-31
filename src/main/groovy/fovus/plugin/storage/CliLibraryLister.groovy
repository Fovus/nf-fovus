package fovus.plugin.storage

import fovus.plugin.CliExecutionResult
import fovus.plugin.FovusConfig
import fovus.plugin.FovusUtil
import fovus.plugin.nio.LibraryLister
import groovy.transform.CompileStatic

/** Lists a Library folder with {@code fovus storage list}. */
@CompileStatic
class CliLibraryLister implements LibraryLister {

    /** The exit status of a CLI that does not accept the path, as a CLI older than the Library does. */
    private static final int USAGE_ERROR = 2

    private final FovusConfig config

    CliLibraryLister(FovusConfig config) {
        this.config = config
    }

    @Override
    String list(String folder) throws IOException {
        final CliExecutionResult result = FovusUtil.executeCommand(
                [config.getCliPath(), '--silence', 'storage', 'list', folder], config.cliEnv())
        if (result.exitCode == 0) return result.output
        final String message = "Unable to list ${folder} with the Fovus CLI: ${config.redactSecret((result.error ?: "").trim())}".toString()
        throw new IOException(result.exitCode == USAGE_ERROR
                ? message + '. Listing the Fovus Library needs a newer Fovus CLI; upgrade it with `pip install --upgrade fovus`'
                : message)
    }
}
