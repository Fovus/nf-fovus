package fovus.plugin.job

import fovus.plugin.FovusConfig
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.Path

class FovusJobClientTest extends Specification {

    @TempDir
    Path tempDir

    /** A client whose Fovus CLI prints {@code output} and exits with {@code exitCode}. */
    private FovusJobClient clientPrinting(String output, int exitCode = 0) {
        final cli = tempDir.resolve('fovus')
        cli.text = "#!/bin/sh\ncat <<'EOF'\n${output}\nEOF\nexit ${exitCode}\n"
        cli.toFile().setExecutable(true)
        return new FovusJobClient(new FovusConfig([pipelineName: 'test', cliPath: cli.toString()]))
    }

    @Unroll
    def 'a job status should be read from the last line of the CLI output (#output)'() {
        expect:
        clientPrinting("Job status:\n${output}").getJobStatus('job-1') == status

        where:
        output                             | status
        'Created'                          | FovusJobStatus.CREATED
        'Running'                          | FovusJobStatus.RUNNING
        'Waiting For License'              | FovusJobStatus.WAITING
        'Scheduled'                        | FovusJobStatus.SCHEDULED
        'Post Processing Running'          | FovusJobStatus.POST_PROCESSING_RUNNING
        'Infrastructure Terminated'        | FovusJobStatus.TERMINATED_INFRA
        'Terminate Failed'                 | FovusJobStatus.TERMINATE_FAILED
        'License Timeout'                  | FovusJobStatus.TIMEOUT
        'Post Processing Failed'           | FovusJobStatus.POST_PROCESSING_FAILED
        'Post Processing Walltime Reached' | FovusJobStatus.POST_PROCESSING_WALLTIME_REACHED
        'Some New Status'                  | FovusJobStatus.UNKNOWN
    }

    def 'a job status lookup should report UNKNOWN when the CLI fails'() {
        expect:
        clientPrinting('Running', 1).getJobStatus('job-1') == FovusJobStatus.UNKNOWN
    }

    def 'a job status lookup should report UNKNOWN, not throw, when the CLI cannot be started'() {
        given:
        def client = new FovusJobClient(new FovusConfig([pipelineName: 'test', cliPath: tempDir.resolve('missing-fovus').toString()]))

        expect:
        client.getJobStatus('job-1') == FovusJobStatus.UNKNOWN
    }
}
