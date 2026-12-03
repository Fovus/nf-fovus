package fovus.plugin

import java.nio.file.Path

/** Plugin configs whose Fovus CLI is a stand-in script, for testing the CLI clients */
class FakeFovusCli {

    /** A config whose Fovus CLI prints {@code output} and exits with {@code exitCode}. */
    static FovusConfig printing(Path dir, String output, int exitCode = 0) {
        final cli = dir.resolve('fovus')
        cli.text = "#!/bin/sh\ncat <<'EOF'\n${output}\nEOF\nexit ${exitCode}\n"
        cli.toFile().setExecutable(true)
        return configWithCli(cli)
    }

    /** A config whose Fovus CLI does not exist, so it cannot be started. */
    static FovusConfig missing(Path dir) {
        return configWithCli(dir.resolve('missing-fovus'))
    }

    private static FovusConfig configWithCli(Path cli) {
        return new FovusConfig([pipelineName: 'test', cliPath: cli.toString()])
    }
}
