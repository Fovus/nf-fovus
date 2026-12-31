package fovus.plugin.storage

import fovus.plugin.FovusConfig
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class CliLibraryListerTest extends Specification {

    @TempDir
    Path tempDir

    /** A config whose Fovus CLI records its arguments, prints {@code stdout} and {@code stderr}, and exits with {@code exitCode}. */
    private FovusConfig cli(String stdout, String stderr, int exitCode) {
        final script = tempDir.resolve('fovus')
        script.text = """#!/bin/sh
printf '%s\\n' "\$@" > '${tempDir.resolve('args')}'
cat <<'EOF'
${stdout}
EOF
cat >&2 <<'EOF'
${stderr}
EOF
exit ${exitCode}
"""
        script.toFile().setExecutable(true)
        return new FovusConfig([pipelineName: 'test', cliPath: script.toString()])
    }

    def 'a folder should be listed with fovus storage list, and its JSON returned as printed'() {
        given:
        def json = '[\n  {"name": "ref.fa", "relativePath": "ref.fa", "type": "file", "size": 4, "lastModified": "2026-11-30T08:15:00Z"}\n]'
        def lister = new CliLibraryLister(cli(json, '', 0))

        when:
        def output = lister.list('/fovus-storage/library/shared/')

        then:
        output.trim() == json
        tempDir.resolve('args').readLines() == ['--silence', 'storage', 'list', '/fovus-storage/library/shared/']
    }

    def 'a failed listing should fail with the folder and the CLI error'() {
        given:
        def lister = new CliLibraryLister(cli('', 'Not signed in', exitCode))

        when:
        lister.list('/fovus-storage/library/shared/')

        then:
        def e = thrown(IOException)
        e.message == message

        where:
        exitCode | message
        1        | 'Unable to list /fovus-storage/library/shared/ with the Fovus CLI: Not signed in'
        2        | 'Unable to list /fovus-storage/library/shared/ with the Fovus CLI: Not signed in. ' +
                   'Listing the Fovus Library needs a newer Fovus CLI; upgrade it with `pip install --upgrade fovus`'
    }
}
