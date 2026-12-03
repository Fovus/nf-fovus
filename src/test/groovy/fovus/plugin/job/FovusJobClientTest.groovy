package fovus.plugin.job

import fovus.plugin.FakeFovusCli
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.Path

class FovusJobClientTest extends Specification {

    @TempDir
    Path tempDir

    @Unroll
    def 'a job status should be read from the last line of the CLI output (#output)'() {
        given:
        def client = new FovusJobClient(FakeFovusCli.printing(tempDir, "Job status:\n${output}"))

        expect:
        client.getJobStatus('job-1') == status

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
        given:
        def client = new FovusJobClient(FakeFovusCli.printing(tempDir, 'Running', 1))

        expect:
        client.getJobStatus('job-1') == FovusJobStatus.UNKNOWN
    }

    def 'a job status lookup should report UNKNOWN, not throw, when the CLI cannot be started'() {
        given:
        def client = new FovusJobClient(FakeFovusCli.missing(tempDir))

        expect:
        client.getJobStatus('job-1') == FovusJobStatus.UNKNOWN
    }
}
