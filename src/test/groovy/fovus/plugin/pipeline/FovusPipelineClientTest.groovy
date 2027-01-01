package fovus.plugin.pipeline

import fovus.plugin.CliExecutionResult
import fovus.plugin.FovusAuthConfig
import fovus.plugin.FovusConfig
import nextflow.BuildInfo
import spock.lang.Specification

class FovusPipelineClientTest extends Specification {

    private static final FovusConfig TEST_CONFIG = new FovusConfig([pipelineName: 'test-pipeline', cliPath: 'fovus'])
    private static final FovusConfig AUTH_CONFIG = new FovusConfig(
            [pipelineName: 'test-pipeline', cliPath: 'fovus'],
            new FovusAuthConfig([email: 'automation@corp.com', personalAccessToken: 'pat-secret-value'],
                                 'secrets.FOVUS_EMAIL', 'secrets.FOVUS_PAT'))
    private static final FovusPipeline TEST_PIPELINE = new FovusPipeline('test-pipeline', 'p-123')
    private static final String RUN_COMMAND = 'nextflow run hello -plugins nf-fovus'

    /** Captures the argv and env the client builds instead of spawning the CLI. */
    private static class CapturingClient extends FovusPipelineClient {
        List<String> captured
        Map<String, String> capturedEnv
        int exitCode = 0
        String output = """{
  "pipelineId": "p-123",
  "name": "test-pipeline",
  "status": "created"
}"""

        @Override
        protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
            captured = command
            capturedEnv = env
            return new CliExecutionResult(exitCode: exitCode, output: output, error: '')
        }
    }

    /** The value of a flag, ie the element following it. */
    private static String flagValue(List<String> command, String flag) {
        final i = command.indexOf(flag)
        return i >= 0 ? command[i + 1] : null
    }

    def 'createPipeline should send the workflow manager version and the run command'() {
        given:
        def client = new CapturingClient()

        when:
        def pipelineId = client.createPipeline(TEST_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        pipelineId == 'p-123'

        and: 'the existing arguments are unchanged'
        client.captured[0..7] == ['fovus', '--silence', 'pipeline', 'create', '--name', 'test-pipeline',
                                  '--workflow-host', 'local']

        and:
        flagValue(client.captured, '--workflow-manager-version') == BuildInfo.version
        flagValue(client.captured, '--run-command') == RUN_COMMAND
    }

    def 'createPipeline should send the benchmark right after the workflow host, before run metadata'() {
        given:
        def client = new CapturingClient()
        def config = new FovusConfig([pipelineName: 'test-pipeline', cliPath: 'fovus', benchmark: 'acme/rnaseq'])

        when:
        client.createPipeline(config, 'test-pipeline', RUN_COMMAND)

        then:
        client.captured[6..10] == ['--workflow-host', 'local', '--json', '--benchmark', 'acme/rnaseq']
        client.captured.indexOf('--run-command') > 10
    }

    def 'createPipeline should send the preset as its own option when the benchmark is #benchmark'() {
        given:
        def client = new CapturingClient()
        def config = new FovusConfig([pipelineName: 'test-pipeline', cliPath: 'fovus', benchmark: benchmark, preset: preset])

        when:
        client.createPipeline(config, 'test-pipeline', RUN_COMMAND)

        then:
        client.captured[9..12] == ['--benchmark', 'acme/rnaseq', '--preset', 'fast']

        where:
        benchmark          | preset
        'acme/rnaseq'      | 'fast'
        'acme/rnaseq:fast' | null
    }

    def 'createPipeline should send --json and no benchmark when none is set'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(TEST_CONFIG, 'test-pipeline')

        then:
        client.captured[6..8] == ['--workflow-host', 'local', '--json']
        !client.captured.contains('--benchmark')
    }

    def 'createPipeline should fail naming the output when no pipeline ID can be read'() {
        given:
        def client = new CapturingClient()
        client.output = output

        when:
        client.createPipeline(TEST_CONFIG, 'test-pipeline')

        then:
        def e = thrown(RuntimeException)
        e.message.startsWith('[FOVUS] Cannot read the pipeline ID from fovus pipeline create:')

        where:
        output << ['Pipeline x created.', '', '{"name": "x"}']
    }

    def 'createPipeline should redact the token and cut the output in the unreadable-ID error'() {
        given:
        def client = new CapturingClient()
        client.output = 'pat-secret-value ' + ('x' * 300)

        when:
        client.createPipeline(AUTH_CONFIG, 'test-pipeline')

        then:
        def e = thrown(RuntimeException)
        !e.message.contains('pat-secret-value')
        e.message.length() < 300
    }

    def 'createPipeline should omit the run command when there is none'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(TEST_CONFIG, 'test-pipeline')

        then:
        !client.captured.contains('--run-command')
        flagValue(client.captured, '--workflow-manager-version') == BuildInfo.version
    }

    def 'updatePipelineStatus should send the status, workflow manager version and run command'() {
        given:
        def client = new CapturingClient()

        when:
        client.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, RUN_COMMAND)

        then:
        client.captured[0..7] == ['fovus', '--silence', 'pipeline', 'update', '--pipeline-id', 'p-123',
                                  '--status', 'RUNNING']

        and:
        flagValue(client.captured, '--workflow-manager-version') == BuildInfo.version
        flagValue(client.captured, '--run-command') == RUN_COMMAND
    }

    def 'updatePipelineStatus should omit the run command when there is none'() {
        given:
        def client = new CapturingClient()

        when:
        client.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.COMPLETED)

        then:
        !client.captured.contains('--run-command')
        flagValue(client.captured, '--status') == 'COMPLETED'
        flagValue(client.captured, '--workflow-manager-version') == BuildInfo.version
    }

    def 'getPipeline should read the benchmark name and qualified reference'() {
        given:
        def client = new CapturingClient()
        client.output = '{"pipelineId":"p-1","name":"x","status":"COMPLETED",' +
                '"benchmark":{"benchmarkId":"b-1","benchmarkName":"rnaseq","qualifiedReference":"@workspace/rnaseq:@workspace/default"}}'

        when:
        def pipeline = client.getPipeline(TEST_CONFIG, 'p-1')

        then:
        pipeline.benchmarkId == 'b-1'
        pipeline.benchmarkName == 'rnaseq'
        pipeline.benchmarkReference == '@workspace/rnaseq:@workspace/default'
        pipeline.describeBenchmark() == '@workspace/rnaseq'
    }

    def 'getPipeline should leave the benchmark empty when the response has none'() {
        given:
        def client = new CapturingClient()
        client.output = output

        when:
        def pipeline = client.getPipeline(TEST_CONFIG, 'p-1')

        then:
        pipeline.benchmarkName == null
        pipeline.benchmarkReference == null
        pipeline.describeBenchmark() == 'none'

        where:
        output << ['{"pipelineId":"p-1","name":"x","status":"COMPLETED"}',
                   '{"pipelineId":"p-1","name":"x","status":"COMPLETED","benchmark":null}',
                   '{"pipelineId":"p-1","name":"x","status":"COMPLETED","benchmark":"rnaseq"}']
    }

    def 'findBenchmarkId should ask Fovus for the benchmark a name stands for'() {
        given:
        def client = new CapturingClient()
        client.output = '{"benchmarkId":"b-1","name":"acme/rnaseq","type":"pipeline"}'

        expect:
        client.findBenchmarkId(TEST_CONFIG, 'acme/old-rnaseq') == 'b-1'
        client.captured == ['fovus', '--silence', 'benchmark', 'get', '--benchmark', 'acme/old-rnaseq', '--json']
    }

    def 'findBenchmarkId should find nothing when the CLI exits with #exitCode and prints #output'() {
        given:
        def client = new CapturingClient()
        client.exitCode = exitCode
        client.output = output

        expect:
        client.findBenchmarkId(TEST_CONFIG, 'no/such-name') == null

        where:
        exitCode | output
        1        | ''
        0        | ''
        0        | 'not JSON'
        0        | '[]'
        0        | '{"name":"a job benchmark"}'
    }

    def 'describeBenchmark should name the benchmark of the reference without its preset, else the name'() {
        expect:
        new FovusPipeline('x', 'p-1', null, name, reference).describeBenchmark() == expected

        where:
        name     | reference                            | expected
        'rnaseq' | '@workspace/rna:@workspace/default'  | '@workspace/rna'
        'rnaseq' | '@workspace/rna'                     | '@workspace/rna'
        'rnaseq' | null                                 | 'rnaseq'
        null     | null                                 | 'none'
    }

    def 'updatePipelineBenchmark should send only the pipeline ID and the benchmark'() {
        given:
        def client = new CapturingClient()

        when:
        client.updatePipelineBenchmark(TEST_CONFIG, 'p-123', 'acme/rnaseq')

        then:
        client.captured == ['fovus', '--silence', 'pipeline', 'update', '--pipeline-id', 'p-123',
                            '--benchmark', 'acme/rnaseq']
    }

    def 'updatePipelineBenchmark should throw the redacted CLI error on a non-zero exit'() {
        given:
        def client = new CapturingClient() {
            @Override
            protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
                return new CliExecutionResult(exitCode: 1, output: '', error: 'no such benchmark pat-secret-value')
            }
        }

        when:
        client.updatePipelineBenchmark(AUTH_CONFIG, 'p-123', 'acme/rnaseq')

        then:
        def e = thrown(RuntimeException)
        e.message.contains('no such benchmark')
        !e.message.contains('pat-secret-value')
    }

    def 'preConfigResources should send the Nextflow config content'() {
        given:
        def client = new CapturingClient()
        def nextflowConfig = "process {\n    ext.maxvCpu = 8\n}\n"

        when:
        client.preConfigResources(TEST_CONFIG, TEST_PIPELINE, [], nextflowConfig)

        then:
        client.captured[0..5] == ['fovus', '--silence', 'pipeline', 'pre-config-resources', '--pipeline-id', 'p-123']

        and: 'the config is passed verbatim as a single argument, needing no escaping'
        flagValue(client.captured, '--pipeline-config') == nextflowConfig
        flagValue(client.captured, '--configurations') == '[]'
    }

    def 'preConfigResources should omit the config flag when there is no config'() {
        given:
        def client = new CapturingClient()

        when:
        client.preConfigResources(TEST_CONFIG, TEST_PIPELINE, [])

        then:
        !client.captured.contains('--pipeline-config')
    }

    def 'preConfigResources should serialise the resource configurations'() {
        given:
        def client = new CapturingClient()
        def configuration = new ResourceConfiguration(benchmarkingProfileName: 'profile', maxvCpu: 8)

        when:
        client.preConfigResources(TEST_CONFIG, TEST_PIPELINE, [configuration])

        then: 'null fields are excluded'
        flagValue(client.captured, '--configurations') == '[{"benchmarkingProfileName":"profile","maxvCpu":8}]'
    }

    def 'preConfigResources should serialise the storage connectors'() {
        given:
        def client = new CapturingClient()
        def configuration = new ResourceConfiguration(benchmarkingProfileName: 'profile',
                                                      storageConnectors: ['reference-genomes'])

        when:
        client.preConfigResources(TEST_CONFIG, TEST_PIPELINE, [configuration])

        then:
        flagValue(client.captured, '--configurations') ==
                '[{"benchmarkingProfileName":"profile","storageConnectors":["reference-genomes"]}]'
    }

    def 'preConfigResources should drop a configuration that still holds closure text'() {
        given:
        def client = new CapturingClient()
        def unresolved = new ResourceConfiguration(
                benchmarkingProfileName: '_nf_config_4553341a$_run_closure6$_closure22$_closure38@6fde6f05')
        def resolved = new ResourceConfiguration(benchmarkingProfileName: 'profile', maxvCpu: 8)

        when:
        client.preConfigResources(TEST_CONFIG, TEST_PIPELINE, [unresolved, resolved])

        then:
        def configurationsJson = flagValue(client.captured, '--configurations')
        !configurationsJson.contains('_nf_config_')
        !configurationsJson.contains('$_closure')
        configurationsJson == '[{"benchmarkingProfileName":"profile","maxvCpu":8}]'
    }

    def 'a failing CLI call should raise an error'() {
        given:
        def client = new CapturingClient() {
            @Override
            protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
                return new CliExecutionResult(exitCode: 1, output: '', error: 'boom')
            }
        }

        when:
        client.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, RUN_COMMAND)

        then:
        def e = thrown(RuntimeException)
        e.message.contains('boom')
    }

    def 'a failing CLI call should redact the configured token from the error message'() {
        given:
        def client = new CapturingClient() {
            @Override
            protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
                return new CliExecutionResult(exitCode: 1, output: '', error: 'boom: pat-secret-value leaked')
            }
        }

        when:
        client.updatePipelineStatus(AUTH_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, RUN_COMMAND)

        then:
        def e = thrown(RuntimeException)
        !e.message.contains('pat-secret-value')
        e.message.contains('[REDACTED]')
    }

    def 'createPipeline should carry no credentials when fovus.auth is not configured'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(TEST_CONFIG, 'test-pipeline')

        then:
        client.capturedEnv.isEmpty()
    }

    def 'createPipeline should carry the configured credentials as environment variables'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(AUTH_CONFIG, 'test-pipeline')

        then:
        client.capturedEnv == [FOVUS_EMAIL: 'automation@corp.com', FOVUS_PAT: 'pat-secret-value']

        and: 'the token never appears on the command line'
        !client.captured.contains('pat-secret-value')
    }

    def 'createPipeline should redact the configured token from the run command before sending it'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(AUTH_CONFIG, 'test-pipeline', 'nextflow run hello --token pat-secret-value')

        then:
        !flagValue(client.captured, '--run-command').contains('pat-secret-value')
        flagValue(client.captured, '--run-command').contains('[REDACTED]')
    }

    def 'createPipeline should share the pipeline with administrators when configured'() {
        given:
        def client = new CapturingClient()
        def config = new FovusConfig([pipelineName: 'test-pipeline', shareWithAdministrators: true])

        when:
        client.createPipeline(config, 'test-pipeline')

        then:
        client.captured.contains('--share-with-administrators')
    }

    def 'createPipeline should not share the pipeline with administrators when disabled or unset'() {
        given:
        def client = new CapturingClient()

        when:
        client.createPipeline(new FovusConfig(configMap), 'test-pipeline')

        then:
        !client.captured.contains('--share-with-administrators')

        where:
        configMap << [[pipelineName: 'test-pipeline', shareWithAdministrators: false],
                      [pipelineName: 'test-pipeline']]
    }
}
