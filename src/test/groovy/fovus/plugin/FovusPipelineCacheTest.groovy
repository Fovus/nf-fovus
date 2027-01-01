package fovus.plugin

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import fovus.plugin.pipeline.FovusPipeline
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.pipeline.FovusPipelineStatus
import fovus.plugin.util.FovusEnvironment
import org.slf4j.LoggerFactory
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class FovusPipelineCacheTest extends Specification {

    private static final FovusConfig TEST_CONFIG = new FovusConfig([pipelineName: 'test-pipeline'])
    private static final FovusConfig STAR_CONFIG = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'star'])
    private static final String RUN_COMMAND = 'nextflow run hello -plugins nf-fovus'

    @TempDir
    Path tempDir

    private ListAppender<ILoggingEvent> log
    private Logger logger
    private Level levelBefore

    def setup() {
        FovusCliVersion.resetForTest()
        FovusPipelineCache.resetForTest()
        logger = LoggerFactory.getLogger(FovusPipelineCache.name) as Logger
        levelBefore = logger.level
        logger.level = Level.INFO
        log = new ListAppender<ILoggingEvent>()
        log.start()
        logger.addAppender(log)
        // The cache resolves against the working directory, which the `test` task points at a
        // scratch dir. Clear it so each spec starts without a cached pipeline.
        new File('.fovus/pipeline_cache.json').delete()
    }

    def cleanup() {
        logger.detachAppender(log)
        logger.level = levelBefore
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

    def 'benchmarkToApply should return #expected for a pipeline with name #benchmarkName and reference #benchmarkReference when fovus.benchmark is #configured'() {
        given:
        def pipeline = new FovusPipeline('test-pipeline', 'p-cached', FovusPipelineStatus.COMPLETED, benchmarkName,
                                         benchmarkReference)

        expect:
        FovusPipelineCache.benchmarkToApply(pipeline, configured) == expected

        where:
        benchmarkName      | benchmarkReference                         | configured          || expected
        null               | null                                       | null                || null
        'default/nextflow' | '@fovus/default/nextflow:@fovus/default'   | null                || null
        'rnaseq'           | null                                       | null                || 'default/nextflow'
        null               | null                                       | 'rnaseq'            || 'rnaseq'
        'RNAseq'           | null                                       | 'rnaseq'            || null
        ' rnaseq '         | null                                       | 'rnaseq'            || null
        'rnaseq'           | null                                       | '@workspace/rnaseq' || null
        'rnaseq'           | '@workspace/rnaseq:@workspace/default'     | 'rnaseq'            || null
        'rnaseq'           | '@workspace/rnaseq:@workspace/default'     | '@workspace/rnaseq' || null
        'RNAseq'           | '@workspace/RNAseq:@personal/fast'         | '@WORKSPACE/rnaseq' || null
        null               | '@workspace/rnaseq:@workspace/default'     | 'rnaseq'            || null
        'rnaseq'           | '@workspace/rnaseq:@workspace/default'     | 'rnaseq:fast'       || null
        // Fovus reports default/nextflow also for a pipeline that never named one, so naming it is always sent
        'default/nextflow' | '@fovus/default/nextflow:@fovus/default'   | 'default/nextflow'  || 'default/nextflow'
        'default/nextflow' | null                                       | '@fovus/default/nextflow' || '@fovus/default/nextflow'
        'rnaseq'           | '@workspace/rnaseq:@workspace/default'     | '@fovus/rnaseq'     || '@fovus/rnaseq'
        null               | '@workspace/rnaseq:@workspace/default'     | 'star'              || 'star'
        'rnaseq'           | null                                       | 'star'              || 'star'
        'rnaseq'           | '@fovus/default/nextflow:@fovus/default'   | null                || null
    }

    def 'getOrCreatePipelineId should update a reused pipeline whose benchmark changed once, before returning, and not again on a second call'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def oldBenchmarkPipeline = new FovusPipeline('test-pipeline', 'p-cached', FovusPipelineStatus.COMPLETED,
                                                     'rnaseq', '@workspace/rnaseq:@workspace/default')
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        def firstPipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline',
                                                                       RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-cached') >> oldBenchmarkPipeline

        then:
        1 * pipelineClient.updatePipelineBenchmark(STAR_CONFIG, 'p-cached', 'star')

        then:
        1 * pipelineClient.setPipeline('test-pipeline', 'p-cached')
        0 * pipelineClient.createPipeline(_, _, _)
        firstPipelineId == 'p-cached'
        def changeLines = log.list.findAll { it.level == Level.INFO }*.formattedMessage
        changeLines == ['[FOVUS] Pipeline test-pipeline: benchmark changed from @workspace/rnaseq to star']

        when:
        def secondPipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline',
                                                                        RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-cached') >> oldBenchmarkPipeline
        0 * pipelineClient.updatePipelineBenchmark(_, _, _)
        1 * pipelineClient.setPipeline('test-pipeline', 'p-cached')
        secondPipelineId == 'p-cached'
        log.list.findAll { it.level == Level.INFO }.size() == 1
    }

    def 'getOrCreatePipelineId should stop when the benchmark update fails, naming the pipeline, both benchmarks, the CLI message and the ways out, and again on a second call'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def oldBenchmarkPipeline = new FovusPipeline('test-pipeline', 'p-cached', FovusPipelineStatus.COMPLETED,
                                                     'rnaseq', '@workspace/rnaseq:@workspace/default')
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-cached') >> oldBenchmarkPipeline
        1 * pipelineClient.updatePipelineBenchmark(STAR_CONFIG, 'p-cached', 'star') >> {
            throw new RuntimeException('Failed to update Fovus pipeline benchmark: Benchmark star was not found')
        }
        0 * pipelineClient.setPipeline(_, _)
        0 * pipelineClient.createPipeline(_, _, _)
        def first = thrown(RuntimeException)
        first.message == '[FOVUS] Cannot change the benchmark of pipeline test-pipeline (p-cached) from ' +
                '@workspace/rnaseq to star: Failed to update Fovus pipeline benchmark: Benchmark star was not found. ' +
                'To run anyway, set fovus.pipelineName to a new name, or set fovus.benchmark to @workspace/rnaseq.'

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-cached') >> oldBenchmarkPipeline
        1 * pipelineClient.updatePipelineBenchmark(STAR_CONFIG, 'p-cached', 'star') >> {
            throw new RuntimeException('Failed to update Fovus pipeline benchmark: Benchmark star was not found')
        }
        0 * pipelineClient.setPipeline(_, _)
        def second = thrown(RuntimeException)
        second.message == first.message
    }

    def 'getOrCreatePipelineId should name default/nextflow again without reporting a change, and only advise a new name when that fails'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'default/nextflow'])
        def pipelineClient = Mock(FovusPipelineClient)
        pipelineClient.getPipeline(config, 'p-cached') >> new FovusPipeline('test-pipeline', 'p-cached',
                FovusPipelineStatus.FAILED, 'default/nextflow', '@fovus/default/nextflow:@fovus/default')
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.updatePipelineBenchmark(config, 'p-cached', 'default/nextflow') >> {
            throw new RuntimeException('2 jobs are not finished')
        }
        def error = thrown(RuntimeException)
        error.message.endsWith('2 jobs are not finished. To run anyway, set fovus.pipelineName to a new name.')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.updatePipelineBenchmark(config, 'p-cached', 'default/nextflow')
        log.list.findAll { it.level == Level.INFO }.isEmpty()
    }

    private static FovusPipeline reusedPipeline(String reference) {
        return new FovusPipeline('test-pipeline', 'p-cached', FovusPipelineStatus.COMPLETED,
                                 FovusPipeline.withoutPreset(reference).tokenize('/').last(), reference)
    }

    def 'getOrCreatePipelineId should warn once, and go on, when a reused pipeline has another preset than #preset'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'rnaseq', preset: preset])
        def pipelineClient = Mock(FovusPipelineClient)
        pipelineClient.getPipeline(config, 'p-cached') >> reusedPipeline('@workspace/rnaseq:@workspace/default')
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        def pipelineIds = (1..2).collect {
            FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)
        }

        then:
        pipelineIds == ['p-cached', 'p-cached']
        0 * pipelineClient.updatePipelineBenchmark(*_)
        def warnings = log.list.findAll { it.level == Level.WARN }*.formattedMessage
        warnings.size() == 1
        warnings[0].contains('keeps the preset @workspace/default')
        warnings[0].contains("`fovus.preset` ${preset}")
        warnings[0].contains('set fovus.pipelineName to a new name')

        where:
        preset << ['fast', '@personal/default']
    }

    def 'getOrCreatePipelineId should not warn about the preset when #description'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'rnaseq', preset: preset])
        def pipelineClient = Mock(FovusPipelineClient)
        pipelineClient.getPipeline(config, 'p-cached') >> reusedPipeline('@workspace/rnaseq:@workspace/Fast')
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        log.list.findAll { it.level == Level.WARN }.isEmpty()

        where:
        description                        | preset
        'none is set'                      | null
        'it is the preset of the pipeline' | 'fast'
        'its scope matches as well'        | '@workspace/fast'
    }

    def 'getOrCreatePipelineId should compare the preset after a benchmark update, which can change it'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'star', preset: 'default'])
        def pipelineClient = Mock(FovusPipelineClient)
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(config, 'p-cached') >> reusedPipeline('@workspace/rnaseq:@workspace/fast')

        then:
        1 * pipelineClient.updatePipelineBenchmark(config, 'p-cached', 'star')

        then:
        1 * pipelineClient.getPipeline(config, 'p-cached') >> reusedPipeline('@workspace/star:@workspace/default')
        log.list.findAll { it.level == Level.WARN }.isEmpty()
    }

    def 'getOrCreatePipelineId should tell the user to remove fovus.benchmark when the update of a pipeline with no benchmark fails'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def noBenchmarkPipeline = new FovusPipeline('test-pipeline', 'p-cached', FovusPipelineStatus.COMPLETED, null,
                                                    null)
        FovusPipelineCache.updatePipelineCache('test-pipeline', 'p-cached')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-cached') >> noBenchmarkPipeline
        1 * pipelineClient.updatePipelineBenchmark(STAR_CONFIG, 'p-cached', 'star') >> {
            throw new RuntimeException('Failed to update Fovus pipeline benchmark: Benchmark star was not found')
        }
        0 * pipelineClient.setPipeline(_, _)
        def failure = thrown(RuntimeException)
        failure.message == '[FOVUS] Cannot change the benchmark of pipeline test-pipeline (p-cached) from ' +
                'none to star: Failed to update Fovus pipeline benchmark: Benchmark star was not found. ' +
                'To run anyway, set fovus.pipelineName to a new name, or remove fovus.benchmark.'
    }

    private void runOnFovusHost(String pipelineId) {
        GroovySpy(FovusEnvironment, global: true)
        FovusEnvironment.isHostedMode() >> true
        FovusEnvironment.getPipelineId() >> pipelineId
    }

    private static FovusPipeline hostedPipeline(String benchmarkName, String benchmarkReference, String benchmarkId = null) {
        return new FovusPipeline('rnaseq run', 'p-hosted', FovusPipelineStatus.RUNNING, benchmarkName,
                                 benchmarkReference, benchmarkId)
    }

    private List<String> warnings() {
        return log.list.findAll { it.level == Level.WARN }*.formattedMessage
    }

    def 'getOrCreatePipelineId should not warn on a hosted run when fovus.benchmark is #configured and the pipeline has #reference'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: configured])
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        pipelineClient.getPipeline(config, 'p-hosted') >> hostedPipeline(name, reference, 'b-1')
        1 * pipelineClient.setPipeline('test-pipeline', 'p-hosted')
        0 * pipelineClient.findBenchmarkId(_, _)
        0 * pipelineClient.updatePipelineBenchmark(_, _, _)
        0 * pipelineClient.createPipeline(_, _, _)
        pipelineId == 'p-hosted'
        warnings().isEmpty()

        where:
        configured                        | name               | reference
        'acme/rnaseq'                     | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default'
        'Acme/RNAseq'                     | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default'
        '@workspace/acme/rnaseq'          | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default'
        'acme/rnaseq:default'             | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default'
        'acme/rnaseq:@workspace/default'  | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default'
        'acme/rnaseq:fast'                | 'acme/rnaseq'      | '@workspace/acme/rnaseq'
        'default/nextflow'                | 'default/nextflow' | '@fovus/default/nextflow:@fovus/default'
        'default/nextflow'                | null               | null
    }

    def 'getOrCreatePipelineId should not read the pipeline of a hosted run whose config names no benchmark'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, TEST_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.setPipeline('test-pipeline', 'p-hosted')
        0 * pipelineClient.getPipeline(_, _)
        pipelineId == 'p-hosted'
        warnings().isEmpty()
    }

    def 'getOrCreatePipelineId should warn once, and go on, when a hosted run has fovus.benchmark #configured and the pipeline has #reference'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: configured])
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when: 'the observer and the executor both look the pipeline up'
        def pipelineIds = (1..2).collect {
            FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)
        }

        then:
        1 * pipelineClient.getPipeline(config, 'p-hosted') >> hostedPipeline(name, reference, 'b-1')
        pipelineClient.findBenchmarkId(config, _) >> foundId
        2 * pipelineClient.setPipeline('test-pipeline', 'p-hosted')
        0 * pipelineClient.updatePipelineBenchmark(_, _, _)
        0 * pipelineClient.createPipeline(_, _, _)
        pipelineIds == ['p-hosted', 'p-hosted']
        warnings() == ["[FOVUS] The workflow manager config names the benchmark ${shown}. This pipeline runs from " +
                "${expected} instead, the benchmark set when the pipeline was created."]

        where:
        configured           | name               | reference                                   | foundId || shown                | expected
        'acme/rnaseq'        | 'default/nextflow' | '@fovus/default/nextflow:@fovus/default'    | 'b-2'   || 'acme/rnaseq'        | 'default/nextflow'
        'no/such-name'       | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default' | null    || 'no/such-name'       | 'acme/rnaseq'
        'default/nextflow'   | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default' | 'b-2'   || 'default/nextflow'   | 'acme/rnaseq'
        '@fovus/acme/rnaseq' | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default' | 'b-2'   || '@fovus/acme/rnaseq' | '@workspace/acme/rnaseq'
        'acme/rnaseq'        | null               | null                                        | 'b-2'   || 'acme/rnaseq'        | 'default/nextflow'
        'acme/other:fast'    | 'acme/rnaseq'      | '@workspace/acme/rnaseq:@workspace/default' | 'b-2'   || 'acme/other'         | 'acme/rnaseq'
    }

    def 'getOrCreatePipelineId should treat an old name of the benchmark of a hosted run as the same benchmark'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: configured])
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when:
        FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(config, 'p-hosted') >>
                hostedPipeline('acme/rnaseq', '@fovus/acme/rnaseq:@fovus/default', 'b-1')
        1 * pipelineClient.findBenchmarkId(config, 'acme/old-rnaseq') >> 'b-1'
        warnings() == expected

        where:
        configured             || expected
        'acme/old-rnaseq'      || []
        'acme/old-rnaseq:fast' || ['[FOVUS] The workflow manager config names the preset fast. This pipeline runs with ' +
                                   'default instead, the preset set when the pipeline was created.']
    }

    def 'getOrCreatePipelineId should warn once, and go on, when a hosted run has the preset #preset and the pipeline has #reference'() {
        given:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: 'default/nextflow', preset: preset])
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when:
        2.times { FovusPipelineCache.getOrCreatePipelineId(pipelineClient, config, 'test-pipeline', RUN_COMMAND) }

        then:
        1 * pipelineClient.getPipeline(config, 'p-hosted') >> hostedPipeline(name, reference, 'b-1')
        warnings() == ["[FOVUS] The workflow manager config names the preset ${preset}. This pipeline runs with " +
                "${expected} instead, the preset set when the pipeline was created."]

        where:
        preset            | name               | reference                                  || expected
        'fast'            | 'default/nextflow' | '@fovus/default/nextflow:@fovus/default'   || 'default'
        '@workspace/fast' | 'default/nextflow' | '@fovus/default/nextflow:@personal/fast'   || '@personal/fast'
        'fast'            | null               | null                                       || 'default'
    }

    def 'getOrCreatePipelineId should go on without a message when Fovus cannot read the pipeline of a hosted run'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        runOnFovusHost('p-hosted')

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline', RUN_COMMAND)

        then:
        1 * pipelineClient.getPipeline(STAR_CONFIG, 'p-hosted') >> { throw new RuntimeException('no access') }
        1 * pipelineClient.setPipeline('test-pipeline', 'p-hosted')
        pipelineId == 'p-hosted'
        warnings().isEmpty()
    }

    def 'getOrCreatePipelineId should not update the benchmark of a newly created pipeline'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)

        when:
        def pipelineId = FovusPipelineCache.getOrCreatePipelineId(pipelineClient, STAR_CONFIG, 'test-pipeline',
                                                                  RUN_COMMAND)

        then:
        1 * pipelineClient.createPipeline(STAR_CONFIG, 'test-pipeline', RUN_COMMAND) >> 'p-new'
        0 * pipelineClient.updatePipelineBenchmark(_, _, _)
        pipelineId == 'p-new'
    }
}
