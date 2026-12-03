package fovus.plugin.task

import fovus.plugin.FovusConfig
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.Path

class FovusTaskClientTest extends Specification {

    @TempDir
    Path tempDir

    /** A client whose Fovus CLI prints {@code output} and exits with {@code exitCode}. */
    private FovusTaskClient clientPrinting(String output, int exitCode = 0) {
        final cli = tempDir.resolve('fovus')
        cli.text = "#!/bin/sh\ncat <<'EOF'\n${output}\nEOF\nexit ${exitCode}\n"
        cli.toFile().setExecutable(true)
        return new FovusTaskClient(new FovusConfig([pipelineName: 'test', cliPath: cli.toString()]))
    }

    @Unroll
    def 'a task status should be read from the CLI output (#output)'() {
        expect:
        clientPrinting(output).getTaskStatus('job-1', 'task-1') == status

        where:
        output                                   | status
        '[{"status": "Pending"}]'                | FovusTaskStatus.CREATED
        '[{"status": "Running"}]'                | FovusTaskStatus.RUNNING
        'Tasks:\n[{"status": "Completed"}]'      | FovusTaskStatus.COMPLETED
        '[{"status": "Walltime Reached"}]'       | FovusTaskStatus.WALLTIME_REACHED
        '[]'                                     | FovusTaskStatus.NOT_FOUND
    }

    @Unroll
    def 'a task status lookup should report UNKNOWN, not throw, when the CLI gives no usable answer (#output)'() {
        expect:
        clientPrinting(output).getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN

        where:
        output << ['Error: network unreachable', '[not json]', '[{"status": "Some New Status"}]']
    }

    def 'a task status lookup should report UNKNOWN when the CLI fails'() {
        expect:
        clientPrinting('[{"status": "Running"}]', 1).getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN
    }

    def 'a task status lookup should report UNKNOWN when the CLI cannot be started'() {
        given:
        def client = new FovusTaskClient(new FovusConfig([pipelineName: 'test', cliPath: tempDir.resolve('missing-fovus').toString()]))

        expect:
        client.getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN
    }
}
