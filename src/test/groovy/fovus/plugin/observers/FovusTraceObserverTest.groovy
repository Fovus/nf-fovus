package fovus.plugin.observers

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import fovus.plugin.FovusConfig
import fovus.plugin.FovusExecutor
import fovus.plugin.job.FovusJobClient
import fovus.plugin.pipeline.FovusPipeline
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.pipeline.FovusPipelineStatus
import fovus.plugin.pipeline.ResourceConfiguration
import nextflow.Session
import nextflow.executor.Executor
import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import org.slf4j.LoggerFactory
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Files
import java.nio.file.Path

class FovusTraceObserverTest extends Specification {

    @TempDir
    Path tempDir

    private ListAppender<ILoggingEvent> warnings
    private Logger observerLogger

    def setup() {
        observerLogger = LoggerFactory.getLogger(FovusTraceObserver.name) as Logger
        warnings = new ListAppender<ILoggingEvent>()
        warnings.start()
        observerLogger.addAppender(warnings)
    }

    def cleanup() {
        observerLogger.detachAppender(warnings)
        warnings.stop()
    }

    /** Write a JSON job config file and return its path, as `ext.jobConfigFile` would name it. */
    private String jobConfigFile(String json) {
        final file = tempDir.resolve('job-config.json')
        Files.write(file, json.bytes)
        return file.toString()
    }

    def 'parseExtensionObject should carry the scaling strategy flags when they are booleans'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'A', isHybridStrategyAllowed: true, isMultiRegionScalingAllowed: false], 'p')

        then:
        configuration.isHybridStrategyAllowed
        configuration.isMultiRegionScalingAllowed == false
    }

    def 'parseExtensionObject should ignore non-boolean scaling strategy flags'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'A', isHybridStrategyAllowed: 'yes', isMultiRegionScalingAllowed: 1], 'p')

        then:
        configuration.isHybridStrategyAllowed == null
        configuration.isMultiRegionScalingAllowed == null
    }

    def 'parseExtensionObject should carry the allowed regions of the ext in order'() {
        given:
        def region = 'us-west-2'

        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'A', allowedRegionList: ['us-east-1', "${region}"]], 'p')

        then:
        configuration.allowedRegionList == ['us-east-1', 'us-west-2']
        configuration.allowedRegionList.every { it instanceof String }
    }

    def 'parseExtensionObject should leave the allowed regions null for #description'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'A'] + extra, 'p')

        then:
        configuration.allowedRegionList == null

        where:
        description              | extra
        'a text value'           | [allowedRegionList: 'us-east-1']
        'an empty list'          | [allowedRegionList: []]
        'a list holding a number'| [allowedRegionList: ['us-east-1', 5]]
        'a null allowedRegionList'| [allowedRegionList: null]
        'no allowedRegionList'   | [:]
    }

    def 'resolveFirstAttemptExt should carry allowed regions computed from params'() {
        given:
        def process = processWithExt(
                [benchmarkingProfileName: 'A', allowedRegionList: { [params.region] }], [region: 'eu-west-1'])

        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                FovusTraceObserver.resolveFirstAttemptExt(process), 'alignReads')

        then:
        configuration.allowedRegionList == ['eu-west-1']
    }

    def 'parseExtensionObject should carry the process name and the resources of an ext with no benchmark'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject([maxvCpu: 64], 'p')

        then:
        configuration.processName == 'p'
        configuration.maxvCpu == 64
        configuration.benchmarkingProfileName == null
        warnings.list.isEmpty()
    }

    def 'parseExtensionObject should send only the process name when the process has no ext'() {
        expect:
        FovusTraceObserver.parseExtensionObject(null, 'p') == new ResourceConfiguration(processName: 'p')
    }

    def 'parseExtensionObject should read ext.benchmark as the benchmarking profile name'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject([benchmark: 'star-align'], 'p')

        then:
        configuration.benchmarkingProfileName == 'star-align'
        configuration.processName == 'p'
    }

    def 'parseExtensionObject should prefer ext.benchmark over ext.benchmarkingProfileName'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmark: 'new', benchmarkingProfileName: 'old'], 'p')
                .benchmarkingProfileName == 'new'
    }

    def 'resolveFirstAttemptExt should resolve an ext.benchmark closure that reads params'() {
        given:
        def process = processWithExt([benchmark: { params.tier == 'tiny' ? 'A' : 'B' }], [tier: 'tiny'])

        expect:
        FovusTraceObserver.parseExtensionObject(FovusTraceObserver.resolveFirstAttemptExt(process), 'p')
                .benchmarkingProfileName == 'A'
    }

    def 'resolveFirstAttemptExt should report the benchmark keys it left out and warn once'() {
        given:
        def process = processWithExt([benchmark: { meta.tool }, maxvCpu: 8])
        def leftOutKeys = [] as Set<String>

        when:
        def ext = FovusTraceObserver.resolveFirstAttemptExt(process, leftOutKeys)

        then:
        ext == [maxvCpu: 8]
        leftOutKeys == ['benchmark'] as Set
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('ext.benchmark')
        warnings.list[0].formattedMessage.contains('alignReads')
    }

    def 'resolveFirstAttemptExt should not fall back to ext.benchmarkingProfileName when ext.benchmark is left out'() {
        given:
        def process = processWithExt([benchmark: { meta.tool }, benchmarkingProfileName: 'old'])

        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                FovusTraceObserver.resolveFirstAttemptExt(process), 'alignReads')

        then:
        configuration.benchmarkingProfileName == null
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('ext.benchmark')
        warnings.list[0].formattedMessage.contains('alignReads')
    }

    def 'parseExtensionObject should leave out a benchmark that is not text, warn once and not fall back'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmark: 42, benchmarkingProfileName: 'old', maxvCpu: 8], 'alignReads')

        then:
        configuration.benchmarkingProfileName == null
        configuration.maxvCpu == 8
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('ext.benchmark')
        warnings.list[0].formattedMessage.contains('alignReads')
    }

    def 'parseExtensionObject should carry the storage connectors of the ext'() {
        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'global-profile',
                 storageConnectors      : ['reference-genomes', 'reference-genomes']], 'alignReads')

        then: 'duplicates are dropped, exactly as they are for a job'
        configuration.storageConnectors == ['reference-genomes']
    }

    def 'parseExtensionObject should leave the connectors unset when none are declared'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmarkingProfileName: 'global-profile'], 'alignReads')
                .storageConnectors == null
    }

    def 'parseExtensionObject should carry the storage connectors of a JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile',
                   jobConfigFile          : jobConfigFile('{"storageConnectors": ["from-job-config", "from-job-config"]}')]

        expect: 'duplicates are dropped, exactly as they are for a job'
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').storageConnectors == ['from-job-config']
    }

    def 'parseExtensionObject should let ext.storageConnectors override the JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile',
                   jobConfigFile          : jobConfigFile('{"storageConnectors": ["from-job-config"]}'),
                   storageConnectors      : ['from-process']]

        expect:
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').storageConnectors == ['from-process']
    }

    def 'parseExtensionObject should carry the allowed regions of a JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile',
                   jobConfigFile          : jobConfigFile(
                           '{"constraints": {"jobConstraints": {"allowedRegionList": ["us-east-1", "us-west-2"]}}}')]

        expect:
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').allowedRegionList == ['us-east-1', 'us-west-2']
    }

    def 'parseExtensionObject should let ext.allowedRegionList override the JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile',
                   jobConfigFile          : jobConfigFile(
                           '{"constraints": {"jobConstraints": {"allowedRegionList": ["us-east-1"]}}}'),
                   allowedRegionList      : ['eu-west-1']]

        expect:
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').allowedRegionList == ['eu-west-1']
    }

    def 'parseExtensionObject should ignore a missing JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile', jobConfigFile: '/no/such/job-config.json']

        expect: 'the job path reports the failure with better context, so it is not raised here'
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').storageConnectors == null
    }

    def 'parseExtensionObject should ignore an unparsable JSON job config file'() {
        given:
        def ext = [benchmarkingProfileName: 'global-profile', jobConfigFile: jobConfigFile('not json at all')]

        expect:
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').storageConnectors == null
    }

    def 'parseExtensionObject should reject a malformed storage connector name'() {
        when:
        FovusTraceObserver.parseExtensionObject(
                [benchmarkingProfileName: 'global-profile', storageConnectors: ['team_shared']], 'alignReads')

        then:
        def error = thrown(Error)
        error.message.contains('team_shared')
    }

    private TaskProcessor processWithExt(Map ext, Map params = [:]) {
        def taskConfig = new TaskConfig([ext: ext])
        taskConfig.setContext([params: params])
        return Mock(TaskProcessor) {
            getName() >> 'alignReads'
            createTaskPreview() >> new TaskRun(config: taskConfig)
        }
    }

    def 'resolveFirstAttemptExt should run a closure profile name with the params of the run'() {
        given:
        def process = processWithExt([benchmarkingProfileName: { params.tier == 'tiny' ? 'A' : 'B' }], [tier: 'tiny'])

        when:
        def ext = FovusTraceObserver.resolveFirstAttemptExt(process)

        then:
        ext.benchmarkingProfileName == 'A'
        FovusTraceObserver.parseExtensionObject(ext, 'alignReads').benchmarkingProfileName == 'A'
    }

    def 'resolveFirstAttemptExt should carry a memory closure and resolve task.attempt as 1'() {
        given:
        def process = processWithExt([
                benchmarkingProfileName: 'A',
                minvCpuMemGiB          : { params.mem },
                walltimeHours          : { task.attempt * 2 }], [mem: 16])

        when:
        def configuration = FovusTraceObserver.parseExtensionObject(
                FovusTraceObserver.resolveFirstAttemptExt(process), 'alignReads')

        then:
        configuration.minvCpuMemGiB == 16
        configuration.walltimeHours == 2
    }

    def 'resolveFirstAttemptExt should leave out a key that cannot be resolved and keep the others'() {
        given:
        def process = processWithExt([
                benchmarkingProfileName: 'A',
                maxvCpu                : 8,
                walltimeHours          : { meta.hours },
                note                   : '_nf_config_4553341a$_run_closure6$_closure22$_closure38@6fde6f05'])

        when:
        def ext = FovusTraceObserver.resolveFirstAttemptExt(process)

        then:
        ext == [benchmarkingProfileName: 'A', maxvCpu: 8]
    }

    def 'resolveFirstAttemptExt should not run an ext closure that pre-configuration does not read'() {
        given:
        def argsClosureWasRun = false
        def process = processWithExt([
                benchmarkingProfileName: 'A',
                args                   : { argsClosureWasRun = true; meta.id }])

        when:
        def ext = FovusTraceObserver.resolveFirstAttemptExt(process)

        then:
        ext == [benchmarkingProfileName: 'A']
        !argsClosureWasRun
    }

    def 'resolveFirstAttemptExt should return an empty map when the process sets no ext'() {
        expect:
        FovusTraceObserver.resolveFirstAttemptExt(processWithExt([:])) == [:]
    }

    def 'parseExtensionObject should leave out a profile name that is not resolved text'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmarkingProfileName: profileName, maxvCpu: 2], 'alignReads')
                == new ResourceConfiguration(processName: 'alignReads', maxvCpu: 2)
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('benchmarkingProfileName')
        warnings.list[0].formattedMessage.contains('alignReads')

        where:
        profileName << [{ 'A' }, '_nf_config_4553341a$_run_closure6$_closure22$_closure38@6fde6f05', 42]
    }

    def 'parseExtensionObject should ignore a time-to-cost ratio that is not text and store a GString as a String'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmarkingProfileName: 'A', timeToCostPriorityRatio: 5], 'p')
                .timeToCostPriorityRatio == null
        def ratio = "${'0.5'}/${'0.5'}"
        FovusTraceObserver.parseExtensionObject([benchmarkingProfileName: 'A', timeToCostPriorityRatio: ratio], 'p')
                .timeToCostPriorityRatio instanceof String
    }

    private static final FovusConfig TEST_CONFIG = new FovusConfig([pipelineName: 'test-pipeline'])
    private static final FovusPipeline TEST_PIPELINE = new FovusPipeline('test-pipeline', 'p-123')

    private TaskProcessor fovusProcess(String name, Map ext) {
        return processOn(name, ext, Mock(FovusExecutor))
    }

    private TaskProcessor processOn(String name, Map ext, Executor executor, Map directives = [:]) {
        def taskConfig = new TaskConfig([ext: ext] + directives)
        taskConfig.setContext([params: [:]])
        return Mock(TaskProcessor) {
            getName() >> name
            getExecutor() >> executor
            createTaskPreview() >> new TaskRun(config: taskConfig)
        }
    }

    def 'onFlowBegin should pre-configure only the Fovus processes once, after setting RUNNING'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))
        observer.onProcessCreate(fovusProcess('alignReads', [benchmarkingProfileName: 'A']))
        observer.onProcessCreate(processOn('localStep', [benchmarkingProfileName: 'B'], Mock(Executor)))

        when:
        observer.onFlowBegin()

        then:
        1 * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, _)

        then:
        1 * pipelineClient.preConfigResources(TEST_CONFIG, TEST_PIPELINE,
                [new ResourceConfiguration(processName: 'alignReads', benchmarkingProfileName: 'A')], _)
    }

    def 'onFlowBegin should set RUNNING but not pre-configure in preview mode'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def session = Mock(Session) { isPreview() >> true }
        def observer = new FovusTraceObserver(session, TEST_CONFIG, pipelineClient, Stub(FovusJobClient))
        observer.onProcessCreate(fovusProcess('alignReads', [benchmarkingProfileName: 'A']))

        when:
        observer.onFlowBegin()

        then:
        1 * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, _)
        0 * pipelineClient.preConfigResources(*_)
    }

    def 'onFlowBegin should still pre-configure when setting RUNNING fails'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))

        when:
        observer.onFlowBegin()

        then:
        thrown(IllegalStateException)
        1 * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.updatePipelineStatus(*_) >> { throw new IllegalStateException('cli down') }
        1 * pipelineClient.preConfigResources(*_)
    }

    def 'onFlowBegin should send one configuration per process even when their ext is identical'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))
        observer.onProcessCreate(fovusProcess('alignReads', [benchmarkingProfileName: 'A']))
        observer.onProcessCreate(fovusProcess('callVariants', [benchmarkingProfileName: 'A']))

        when:
        observer.onFlowBegin()

        then:
        1 * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.preConfigResources(TEST_CONFIG, TEST_PIPELINE,
                { it as Set == [new ResourceConfiguration(processName: 'alignReads', benchmarkingProfileName: 'A'),
                                new ResourceConfiguration(processName: 'callVariants', benchmarkingProfileName: 'A')] as Set
                  && it.size() == 2 }, _)
    }

    def 'onFlowBegin should not pre-configure again when it fires a second time'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))

        when:
        observer.onFlowBegin()
        observer.onFlowBegin()

        then:
        _ * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.preConfigResources(*_)
    }

    def 'onFlowBegin should send a configuration for a process that declares no benchmark'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))
        observer.onProcessCreate(fovusProcess('alignReads', [maxvCpu: 8]))

        when:
        observer.onFlowBegin()

        then:
        _ * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.preConfigResources(TEST_CONFIG, TEST_PIPELINE,
                [new ResourceConfiguration(processName: 'alignReads', maxvCpu: 8)], _)
    }

    def 'onProcessCreate should record the processes whose benchmark was left out and warn once for each'() {
        given:
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, Mock(FovusPipelineClient), Stub(FovusJobClient))

        when:
        observer.onProcessCreate(fovusProcess('star-align', [benchmark: { meta.tool }]))
        observer.onProcessCreate(fovusProcess('fastqc', [benchmark: 'fastqc-profile']))
        observer.onProcessCreate(fovusProcess('trim', [maxvCpu: 2]))

        then:
        observer.unresolvedBenchmarkProcesses == ['star-align'] as Set
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('star-align')
    }

    def 'onProcessCreate should record a process whose benchmark is not text'() {
        given:
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, Mock(FovusPipelineClient), Stub(FovusJobClient))

        when:
        observer.onProcessCreate(fovusProcess('star-align', [benchmarkingProfileName: 42]))

        then:
        observer.unresolvedBenchmarkProcesses == ['star-align'] as Set
        observer.resourceConfigurations['star-align'] == new ResourceConfiguration(processName: 'star-align')
        warnings.list.size() == 1
        warnings.list[0].formattedMessage.contains('benchmarkingProfileName')
        warnings.list[0].formattedMessage.contains('star-align')
    }

    def 'onProcessCreate should record nothing when a process sets a text benchmark or none'() {
        given:
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, Mock(FovusPipelineClient), Stub(FovusJobClient))

        when:
        observer.onProcessCreate(fovusProcess('fastqc', [benchmark: 'fastqc-profile']))
        observer.onProcessCreate(fovusProcess('trim', [:]))

        then:
        observer.unresolvedBenchmarkProcesses.isEmpty()
        warnings.list.isEmpty()
    }

    private List<ILoggingEvent> warningsAboutOneBenchmarkForAll(Map fovusSettings, Map<String, Map> extByProcess) {
        def config = new FovusConfig([pipelineName: 'test-pipeline'] + fovusSettings)
        def pipelineClient = Mock(FovusPipelineClient)
        pipelineClient.getPipeline() >> TEST_PIPELINE
        def observer = new FovusTraceObserver(Mock(Session), config, pipelineClient, Stub(FovusJobClient))
        extByProcess.each { name, ext -> observer.onProcessCreate(fovusProcess(name, ext)) }
        warnings.list.clear()

        observer.onFlowBegin()

        return warnings.list.findAll { it.formattedMessage.contains('for every process') }
    }

    def 'onFlowBegin should warn once when fovus.benchmark names the benchmark of every process'() {
        when:
        def events = warningsAboutOneBenchmarkForAll([benchmark: 'baseline-profile'],
                ['star-align': [benchmark: 'star-align'], fastqc: [benchmarkingProfileName: ' STAR-ALIGN ']])

        then:
        events.size() == 1
        events[0].formattedMessage.toLowerCase().contains('benchmark star-align,')
        events[0].formattedMessage.contains('overrides the pipeline benchmark (`fovus.benchmark`) for every process')
        events[0].formattedMessage.contains('process map and the baseline are not used')
    }

    def 'onFlowBegin should not warn about one benchmark for all when #description'() {
        expect:
        warningsAboutOneBenchmarkForAll(fovusSettings, extByProcess).isEmpty()

        where:
        description                              | fovusSettings                    | extByProcess
        'fovus.benchmark is unset'               | [:]                              | ['a': [benchmark: 'star-align']]
        'one process names no benchmark'         | [benchmark: 'baseline-profile']  | ['a': [benchmark: 'star-align'], 'b': [maxvCpu: 2]]
        'one process names another benchmark'    | [benchmark: 'baseline-profile']        | ['a': [benchmark: 'star-align'], 'b': [benchmark: 'fastqc']]
        'no process is counted'                  | [benchmark: 'baseline-profile']        | [:]
        'every process names Default CPU'        | [benchmark: 'baseline-profile']  | ['a': [benchmarkingProfileName: 'Default CPU']]
        'every process names Default GPU'        | [benchmark: 'baseline-profile']  | ['a': [benchmarkingProfileName: 'default gpu']]
        'every process names Default'            | [benchmark: 'baseline-profile']  | ['a': [benchmarkingProfileName: 'Default']]
    }

    def 'onFlowBegin should not count a process whose benchmark was left out'() {
        when:
        def events = warningsAboutOneBenchmarkForAll([benchmark: 'baseline-profile'],
                ['star-align': [benchmark: 'star-align'], other: [benchmark: { meta.tool }]])

        then:
        events.size() == 1
    }

    def 'onProcessCreate should not record a process whose benchmark is resolved when its profile name is left out'() {
        given:
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, Mock(FovusPipelineClient), Stub(FovusJobClient))

        when:
        observer.onProcessCreate(fovusProcess('star-align', [benchmark: 'star-align', benchmarkingProfileName: { meta.tool }]))

        then:
        observer.unresolvedBenchmarkProcesses.isEmpty()
    }

    def 'parseExtensionObject should treat a blank benchmark as no benchmark'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmark: '  '], 'p').benchmarkingProfileName == null
        warnings.list.isEmpty()
    }

    def 'parseExtensionObject should use the profile name when benchmark is blank'() {
        expect:
        FovusTraceObserver.parseExtensionObject([benchmark: '  ', benchmarkingProfileName: 'Default CPU'], 'p').benchmarkingProfileName == 'Default CPU'
    }

    private FovusTraceObserver observerOf(Session session, FovusPipelineClient pipelineClient, FovusJobClient jobClient,
                                          Map<String, Map> extByProcess) {
        def observer = new FovusTraceObserver(session, TEST_CONFIG, pipelineClient, jobClient)
        extByProcess.each { name, ext -> observer.onProcessCreate(fovusProcess(name, ext)) }
        return observer
    }

    def 'onFlowBegin should stop the run before the pre-configuration when Fovus has no benchmark for its unnamed processes'() {
        given:
        def session = Mock(Session)
        def jobClient = Mock(FovusJobClient)
        def pipelineClient = Mock(FovusPipelineClient) { getPipeline() >> TEST_PIPELINE }
        def observer = observerOf(session, pipelineClient, jobClient,
                ['align': [benchmark: 'star-align'], 'trim': [:], 'QC:FASTQC': [benchmarkingProfileName: 'Default']])

        when:
        observer.onFlowBegin()

        then: 'one lookup answers for the whole pipeline'
        1 * jobClient.getDefaultJobConfig(null, 'p-123', _) >> '{}\n'
        1 * session.abort({ Throwable cause ->
            cause.message.contains('No benchmark is set for QC:FASTQC, trim.') && cause.message.contains('fovus.benchmark')
        })
        0 * pipelineClient.preConfigResources(*_)
        0 * pipelineClient.updatePipelineStatus(*_)
    }

    def 'onFlowBegin should start the run when #description'() {
        given:
        def session = Mock(Session)
        def jobClient = Mock(FovusJobClient)
        def pipelineClient = Mock(FovusPipelineClient) { getPipeline() >> TEST_PIPELINE }
        def observer = observerOf(session, pipelineClient, jobClient, extByProcess)

        when:
        observer.onFlowBegin()

        then:
        lookups * jobClient.getDefaultJobConfig(null, 'p-123', _) >> reply
        0 * session.abort(*_)
        1 * pipelineClient.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, _)

        where:
        description                                        | extByProcess                                      | reply                       | lookups
        'the pipeline has a benchmark'                     | ['trim': [:]]                                     | '{"benchmark": "a/base"}\n' | 1
        'every process names a benchmark'                  | ['trim': [benchmark: 'a'], 'qc': [benchmark: 'b']] | '{}\n'                      | 0
        'the lookup fails'                                 | ['trim': [:]]                                     | null                        | 1
        'the only unnamed benchmark resolves with the job' | ['trim': [benchmark: { meta.tool }]]              | '{}\n'                      | 0
        'the job config file cannot be read'               | ['trim': [jobConfigFile: '/no/such/file.json']]   | '{}\n'                      | 0
    }

    private static final String PRESET_CONFIG = '''{
        "environment": {"containerized": {"container": "Docker", "version": "1", "imagePath": "ubuntu"}},
        "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"], "allowedRegionList": ["eu-west-1"]}, "taskConstraints": {}},
        "objective": {}, "workload": {}, "keywordSearchInput": [], "storageConnectors": ["genomes"]
    }'''

    def 'onFlowBegin should pre-configure the plain benchmark with the connectors and regions of the preset when ext is #ext'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient) { getPipeline() >> TEST_PIPELINE }
        def jobClient = Mock(FovusJobClient)
        jobClient.getPresetJobConfig('star', 'fast') >> PRESET_CONFIG

        when:
        observerOf(Mock(Session), pipelineClient, jobClient, ['align': ext]).onFlowBegin()

        then:
        1 * pipelineClient.preConfigResources(TEST_CONFIG, TEST_PIPELINE, { List<ResourceConfiguration> sent ->
            sent.size() == 1 && sent[0].benchmarkingProfileName == 'star' && sent[0].storageConnectors == connectors &&
                    sent[0].allowedRegionList == regions
        }, _)

        where:
        ext                                                                                          | connectors  | regions
        [benchmark: 'star', preset: 'fast']                                                          | ['genomes'] | ['eu-west-1']
        [benchmark: 'star:fast']                                                                     | ['genomes'] | ['eu-west-1']
        [benchmark: 'star:fast', storageConnectors: [], allowedRegionList: ['us-east-1']]            | []          | ['us-east-1']
        [benchmark: 'star']                                                                          | null        | null
    }

    private static final String SIZED_PRESET_CONFIG = '''{
        "constraints": {
            "jobConstraints": {"computingDevice": "cpu + gpu", "supportedCpuArchitectures": ["x86-64"], "allowPreemptible": true,
                "enableHyperthreading": true, "isHybridStrategyAllowed": true, "isMultiRegionScalingAllowed": true,
                "isResumableWorkload": true, "isMemoryAutoRetryEnabled": true},
            "taskConstraints": {"minvCpu": 2, "maxvCpu": 4, "minvCpuMemGiB": 8, "minGpu": 1, "maxGpu": 2, "minGpuMemGiB": 16,
                "storageGiB": 7, "walltimeHours": 6}
        },
        "objective": {"timeToCostPriorityRatio": "0.9/0.1"}
    }'''

    private ResourceConfiguration preConfiguredWith(String presetConfig, Map ext, Map directives = [:]) {
        def pipelineClient = Mock(FovusPipelineClient) { getPipeline() >> TEST_PIPELINE }
        def jobClient = Stub(FovusJobClient) { getPresetJobConfig('star', 'fast') >> presetConfig }
        List<ResourceConfiguration> sent = []
        pipelineClient.preConfigResources(*_) >> { arguments -> sent.addAll(arguments[2] as List<ResourceConfiguration>) }
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, jobClient)
        observer.onProcessCreate(processOn('align', ext, Mock(FovusExecutor), directives))
        observer.onFlowBegin()
        assert sent.size() == 1
        return sent[0]
    }

    def 'onFlowBegin should pre-configure the resources and the objective of the preset'() {
        when:
        def sent = preConfiguredWith(SIZED_PRESET_CONFIG, [benchmark: 'star:fast'])

        then:
        sent.timeToCostPriorityRatio == '0.9/0.1'
        [sent.minvCpu, sent.maxvCpu, sent.minvCpuMemGiB] == [2, 4, 8]
        [sent.minGpu, sent.maxGpu, sent.minGpuMemGiB] == [1, 2, 16]
        [sent.storageGiB, sent.walltimeHours] == [7, 6]
        sent.computingDevice == 'cpu + gpu'
        sent.supportedCpuArchitectures == ['x86-64'] as String[]
        [sent.allowPreemptible, sent.enableHyperthreading, sent.isHybridStrategyAllowed, sent.isMultiRegionScalingAllowed,
         sent.isResumableWorkload, sent.isMemoryAutoRetryEnabled].every { it == true }
    }

    def 'onFlowBegin should pre-configure the ext values over those of the preset, also when they are false or zero'() {
        when:
        def sent = preConfiguredWith(SIZED_PRESET_CONFIG,
                [benchmark: 'star:fast', timeToCostPriorityRatio: '0.2/0.8', minvCpu: 3, minGpu: 0, allowPreemptible: false])

        then:
        [sent.timeToCostPriorityRatio, sent.minvCpu, sent.minGpu, sent.allowPreemptible] == ['0.2/0.8', 3, 0, false]
        [sent.maxvCpu, sent.maxGpu, sent.enableHyperthreading] == [4, 2, true]
    }

    def 'onFlowBegin should pre-configure the values a job sends for the settings its preset leaves out'() {
        when:
        def sent = preConfiguredWith('{"constraints": {"taskConstraints": {"minvCpu": 2}}}', [benchmark: 'star:fast'])

        then:
        [sent.minvCpu, sent.maxvCpu, sent.storageGiB] == [2, 192, 100]
        sent.timeToCostPriorityRatio == '0.5/0.5'
        sent.isMultiRegionScalingAllowed == false
    }

    def 'onFlowBegin should pre-configure #storageGiB GiB of storage with a preset, ext #ext and disk #disk'() {
        expect:
        preConfiguredWith(SIZED_PRESET_CONFIG, [benchmark: 'star:fast'] + ext, [disk: disk]).storageGiB == storageGiB

        where:
        ext              | disk              || storageGiB
        [:]              | '50 GB'           || 50
        [storageGiB: 20] | '50 GB'           || 20
        [:]              | '100 MB'          || 7
        [:]              | ({ meta.disk })   || 7
    }

    def 'onFlowBegin should leave the resources to Fovus when the process has no preset'() {
        when:
        def sent = preConfiguredWith(SIZED_PRESET_CONFIG, [benchmark: 'star'], [disk: '50 GB'])

        then:
        [sent.timeToCostPriorityRatio, sent.minvCpu, sent.storageGiB, sent.isMultiRegionScalingAllowed].every { it == null }
    }

    def 'onFlowBegin should stop the run when a preset cannot be used'() {
        given:
        def session = Mock(Session)
        def pipelineClient = Mock(FovusPipelineClient) { getPipeline() >> TEST_PIPELINE }
        def jobClient = Mock(FovusJobClient)
        jobClient.getPresetJobConfig('star', 'nope') >> { throw new RuntimeException('No preset is named nope') }

        when:
        observerOf(session, pipelineClient, jobClient, ['align': ext]).onFlowBegin()

        then:
        1 * session.abort({ Throwable cause -> cause.message.contains(expectedMessage) })
        0 * pipelineClient.preConfigResources(*_)
        0 * pipelineClient.updatePipelineStatus(*_)

        where:
        ext                                 | expectedMessage
        [benchmark: 'star', preset: 'nope'] | 'No preset is named nope'
        [preset: 'fast']                    | '`ext.preset` needs `ext.benchmark`'
    }

    def 'onFlowBegin should keep going when the pre-configuration fails'() {
        given:
        def pipelineClient = Mock(FovusPipelineClient)
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, pipelineClient, Stub(FovusJobClient))
        pipelineClient.preConfigResources(*_) >> { throw new IllegalStateException('cli down') }

        when:
        observer.onFlowBegin()

        then:
        noExceptionThrown()
        _ * pipelineClient.getPipeline() >> TEST_PIPELINE
        1 * pipelineClient.updatePipelineStatus(TEST_CONFIG, TEST_PIPELINE, FovusPipelineStatus.RUNNING, _)
    }

    def 'onProcessCreate should not throw when the process cannot be read'() {
        given:
        def process = Mock(TaskProcessor) {
            getName() >> 'broken'
            getExecutor() >> Mock(FovusExecutor)
            createTaskPreview() >> { throw new IllegalStateException('no preview') }
        }
        def observer = new FovusTraceObserver(Mock(Session), TEST_CONFIG, Mock(FovusPipelineClient), Stub(FovusJobClient))

        when:
        observer.onProcessCreate(process)

        then:
        noExceptionThrown()
    }
}
