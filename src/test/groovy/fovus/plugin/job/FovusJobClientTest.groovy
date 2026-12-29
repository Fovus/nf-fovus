package fovus.plugin.job

import fovus.plugin.CliExecutionResult
import fovus.plugin.FakeFovusCli
import fovus.plugin.FovusConfig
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

    private static final String FASTQC = 'NFCORE_RNASEQ:RNASEQ:FASTQC'

    /** Records every CLI command instead of running it; each call prints a different config. */
    private static class CapturingClient extends FovusJobClient {
        List<List<String>> commands = []

        CapturingClient() {
            super(new FovusConfig([pipelineName: 'test', cliPath: 'fovus']))
        }

        @Override
        protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
            commands << command
            return new CliExecutionResult(exitCode: 0, output: "{\"call\": ${commands.size()}}", error: '')
        }
    }

    def setup() {
        FovusJobClient.jobConfigCache.clear()
    }

    def 'get-default-config should send the pipeline ID and process, and no benchmark name, when none is given'() {
        given:
        def client = new CapturingClient()

        when:
        client.getDefaultJobConfig(null, 'p1', FASTQC)

        then:
        client.commands == [['fovus', 'job', 'get-default-config', '--pipeline-id', 'p1', '--process', FASTQC]]
    }

    def 'get-default-config should send the benchmark name as before when one is given'() {
        given:
        def client = new CapturingClient()

        when:
        client.getDefaultJobConfig('star-align', null, null)

        then:
        client.commands == [['fovus', 'job', 'get-default-config', '--benchmarking-profile-name', 'star-align']]
    }

    def 'get-default-config should send the benchmark name, pipeline ID and process together'() {
        given:
        def client = new CapturingClient()

        when:
        client.getDefaultJobConfig('star-align', 'p1', FASTQC)

        then:
        client.commands == [['fovus', 'job', 'get-default-config', '--benchmarking-profile-name', 'star-align',
                             '--pipeline-id', 'p1', '--process', FASTQC]]
    }

    def 'get-default-config should not send a process without a pipeline ID, which the CLI rejects'() {
        given:
        def client = new CapturingClient()

        when:
        client.getDefaultJobConfig('star-align', null, FASTQC)

        then:
        client.commands == [['fovus', 'job', 'get-default-config', '--benchmarking-profile-name', 'star-align']]
    }

    def 'get-default-config should cache each process of a pipeline on its own'() {
        given:
        def client = new CapturingClient()

        when:
        def fastqc = client.getDefaultJobConfig(null, 'p1', FASTQC)
        def star = client.getDefaultJobConfig(null, 'p1', 'NFCORE_RNASEQ:RNASEQ:STAR_ALIGN')
        def fastqcAgain = client.getDefaultJobConfig(null, 'p1', FASTQC)

        then:
        client.commands.size() == 2
        fastqc != star
        fastqcAgain == fastqc
    }

    def 'preset print should send the benchmark and the preset, and be cached per preset'() {
        given:
        def client = new CapturingClient()

        when:
        def fast = client.getPresetJobConfig('acme/star', '@personal/fast')
        client.getPresetJobConfig('acme/star', 'cheap')
        def fastAgain = client.getPresetJobConfig('acme/star', '@personal/fast')

        then:
        client.commands == [
                ['fovus', '--silence', 'benchmark', 'preset', 'print', '--benchmark', 'acme/star', '--preset', '@personal/fast'],
                ['fovus', '--silence', 'benchmark', 'preset', 'print', '--benchmark', 'acme/star', '--preset', 'cheap']]
        fastAgain == fast
    }

    def 'a preset that cannot be read should stop with the message of the CLI, without its color codes'() {
        given:
        def client = new FovusJobClient(new FovusConfig([pipelineName: 'test', cliPath: 'fovus'])) {
            @Override
            protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
                return new CliExecutionResult(exitCode: 1, output: '',
                        error: 'Authenticating...\nError: \u001B[91mNo preset is named nope on benchmark star.\u001B[0m\n')
            }
        }

        when:
        client.getPresetJobConfig('star', 'nope')

        then:
        def error = thrown(RuntimeException)
        error.message == '[FOVUS] Cannot read the preset nope of benchmark star: No preset is named nope on benchmark star.'
    }

    def 'job create should send the process name when one is given'() {
        given:
        def client = new CapturingClient()

        when:
        client.createJob('config.json', 'jobs', 'p1', ['ab/'], 'FASTQC_1', false, FASTQC)

        then:
        final command = client.commands[0]
        command[command.indexOf('--process') + 1] == FASTQC
        command.count('--process') == 1
    }

    def 'job create should not send a process when none is given'() {
        given:
        def client = new CapturingClient()

        when:
        client.createJob('config.json', 'jobs', 'p1', ['ab/'], 'FASTQC_1', false, null)

        then:
        !client.commands[0].contains('--process')
    }

    def 'job create should not send a process without a pipeline ID, which the CLI rejects'() {
        given:
        def client = new CapturingClient()

        when:
        client.createJob('config.json', 'jobs', null, ['ab/'], 'FASTQC_1', false, FASTQC)

        then:
        !client.commands[0].contains('--process')
    }
}
