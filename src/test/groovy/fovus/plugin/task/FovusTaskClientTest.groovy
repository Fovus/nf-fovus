package fovus.plugin.task

import fovus.plugin.FakeFovusCli
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.Path

class FovusTaskClientTest extends Specification {

    @TempDir
    Path tempDir

    @Unroll
    def 'a task status should be read from the CLI output (#output)'() {
        given:
        def client = new FovusTaskClient(FakeFovusCli.printing(tempDir, output))

        expect:
        client.getTaskStatus('job-1', 'task-1') == status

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
        given:
        def client = new FovusTaskClient(FakeFovusCli.printing(tempDir, output))

        expect:
        client.getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN

        where:
        output << ['Error: network unreachable', '[not json]', '[{"status": "Some New Status"}]']
    }

    def 'a task status lookup should report UNKNOWN when the CLI fails'() {
        given:
        def client = new FovusTaskClient(FakeFovusCli.printing(tempDir, '[{"status": "Running"}]', 1))

        expect:
        client.getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN
    }

    def 'a task status lookup should report UNKNOWN when the CLI cannot be started'() {
        given:
        def client = new FovusTaskClient(FakeFovusCli.missing(tempDir))

        expect:
        client.getTaskStatus('job-1', 'task-1') == FovusTaskStatus.UNKNOWN
    }
}
