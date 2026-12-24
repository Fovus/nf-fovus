package fovus.plugin

import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.util.FovusEnvironment
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class FovusPipelineCacheTest extends Specification {

    private static final FovusConfig TEST_CONFIG = new FovusConfig([pipelineName: 'test-pipeline'])
    private static final String RUN_COMMAND = 'nextflow run hello -plugins nf-fovus'

    @TempDir
    Path tempDir

    def setup() {
        FovusCliVersion.resetForTest()
        // The cache resolves against the working directory, which the `test` task points at a
        // scratch dir. Clear it so each spec starts without a cached pipeline.
        new File('.fovus/pipeline_cache.json').delete()
    }

    def cleanupSpec() {
        new File('.fovus/pipeline_cache.json').delete()
    }

    def 'getOrCreatePipelineId should pass the run command through to createPipeline'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, TEST_CONFIG, 'test-pipeline',
                                                                  RUN_COMMAND)

        then:
        1 * pipelineClient.createPipeline(TEST_CONFIG, 'test-pipeline', RUN_COMMAND) >> 'p-123'
        pipelineId == 'p-123'
    }

    def 'getOrCreatePipelineId should pass a null run command when none is given'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, TEST_CONFIG, 'test-pipeline')

        then:
        1 * pipelineClient.createPipeline(TEST_CONFIG, 'test-pipeline', null) >> 'p-123'
        pipelineId == 'p-123'
    }

    def 'getOrCreatePipelineId should reuse a cached pipeline without creating a new one'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, TEST_CONFIG, 'test-pipeline',
                                                                  RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(TEST_CONFIG, 'p-cached') >> new fovus.plugin.pipeline.FovusPipeline(
                'test-pipeline', 'p-cached', fovus.plugin.pipeline.FovusPipelineStatus.CREATED)
        1 * pipelineClient.setPipeline('test-pipeline', 'p-cached')
        0 * pipelineClient.createPipeline(_, _, _)
        pipelineId == 'p-cached'
    }

    def 'getOrCreatePipelineId should stop on a CLI older than the minimum before any pipeline call'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, TEST_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.readCliVersion(TEST_CONFIG) >> 'fovus, version 2.0.74'
        def error = thrown(RuntimeException)
        error.message.contains('pip install --upgrade fovus')
        0 * pipelineClient.getPipeline(_, _)
        0 * pipelineClient.createPipeline(_, _, _)
    }

    def 'getOrCreatePipelineId should stop on a CLI older than the minimum in hosted mode'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def config = FakeFovusCli.printing(tempDir, 'fovus, version 2.0.74')
        GroovySpy(FovusEnvironment, global: true)
        FovusEnvironment.isHostedMode() >> true
        FovusEnvironment.getPipelineId() >> 'p-hosted'

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.readCliVersion(config) >> 'fovus, version 2.0.74'
        thrown(RuntimeException)
        0 * pipelineClient.setPipeline(_, _)
        0 * pipelineClient.createPipeline(_, _, _)
    }
}
