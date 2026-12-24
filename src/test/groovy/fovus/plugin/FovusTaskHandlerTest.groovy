package fovus.plugin

import fovus.plugin.job.FovusJobClient
import fovus.plugin.job.FovusJobStatus
import fovus.plugin.pipeline.FovusPipeline
import fovus.plugin.pipeline.FovusPipelineClient
import fovus.plugin.storage.WorkDirStorage
import fovus.plugin.task.FovusTaskClient
import fovus.plugin.task.FovusTaskStatus
import nextflow.exception.ProcessException
import nextflow.processor.TaskArrayRun
import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.Path

class FovusTaskHandlerTest extends Specification {

    @TempDir
    Path workDir

    def setup() {
        FovusJobClient.jobConfigCache.clear()
    }

    /** A handler for a submitted, running task whose Fovus task reports {@code fovusStatus}. */
    private FovusTaskHandler runningHandler(FovusTaskStatus fovusStatus) {
        final handler = newHandler()
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> fovusStatus }
        handler.status = TaskStatus.RUNNING
        return handler
    }

    /** A handler for a task just submitted as Fovus job {@code job-1}, with no Fovus status stubbed yet. */
    private FovusTaskHandler newHandler() {
        final jobConfigFile = workDir.resolve('job_config.json')
        jobConfigFile.text = '''{
            "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
            "constraints": {"jobConstraints": {}, "taskConstraints": {}},
            "objective": {},
            "workload": {}
        }'''
        final task = new TaskRun(name: 'align (1)', workDir: workDir, processor: Stub(TaskProcessor),
                config: new TaskConfig([ext: [jobConfigFile: jobConfigFile.toString()]]))
        return submitted(new FovusTaskHandler(task, newExecutor()))
    }

    /** A handler for an array of one task, just submitted as Fovus job {@code job-1}. */
    private FovusTaskHandler newArrayHandler() {
        final array = new TaskArrayRun(name: 'align', workDir: workDir, processor: Stub(TaskProcessor),
                config: new TaskConfig([:]), children: [newHandler()])
        return submitted(new FovusTaskHandler(array, newExecutor()))
    }

    private FovusExecutor newExecutor() {
        final executor = new FovusExecutor()
        executor.fovusConfig = new FovusConfig()
        executor.pipelineClient = Stub(FovusPipelineClient) { getPipeline() >> new FovusPipeline('test', 'p-1') }
        return executor
    }

    private FovusTaskHandler submitted(FovusTaskHandler handler) {
        handler.jobClient = Stub(FovusJobClient)   // never run the real Fovus CLI
        handler.jobId = 'job-1'
        handler.status = TaskStatus.SUBMITTED
        return handler
    }

    @Unroll
    def 'a finished task should pass or fail on its exit code (#exitCode) alone, whatever Fovus reports (#fovusStatus)'() {
        given:
        def handler = runningHandler(fovusStatus)
        workDir.resolve(TaskRun.CMD_EXIT).text = exitCode

        when:
        def completed = handler.checkIfCompleted()

        then:
        completed
        handler.task.exitStatus == exitStatus
        handler.task.error == null

        where:
        fovusStatus                      | exitCode | exitStatus
        FovusTaskStatus.COMPLETED        | '0'      | 0
        FovusTaskStatus.COMPLETED        | '1'      | 1
        FovusTaskStatus.FAILED           | '0'      | 0
        FovusTaskStatus.FAILED           | '137'    | 137
        FovusTaskStatus.WALLTIME_REACHED | '143'    | 143
        FovusTaskStatus.TERMINATED       | '143'    | 143
        FovusTaskStatus.UNCOMPLETE       | '1'      | 1
    }

    @Unroll
    def 'a task that finished without an exit code should fail with the reason Fovus gives (#fovusStatus)'() {
        given:
        def handler = runningHandler(fovusStatus)

        when:
        def completed = handler.checkIfCompleted()

        then:
        completed
        handler.task.exitStatus == Integer.MAX_VALUE
        handler.task.error instanceof ProcessException
        handler.task.error.message.contains(reason)

        where:
        fovusStatus                      | reason
        FovusTaskStatus.FAILED           | 'failed'
        FovusTaskStatus.WALLTIME_REACHED | 'walltime reached'
        FovusTaskStatus.TERMINATED       | 'terminated'
        FovusTaskStatus.UNCOMPLETE       | 'uncomplete'
    }

    def 'a task should not finish while Fovus still reports it running, even once its exit code is written'() {
        given:
        def handler = runningHandler(FovusTaskStatus.RUNNING)
        workDir.resolve(TaskRun.CMD_EXIT).text = '0'

        expect:
        !handler.checkIfCompleted()
    }

    def 'a task whose job is still queued should keep waiting, however long, without looking up its task'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.CREATED }
        handler.taskClient = Mock(FovusTaskClient)

        when:
        def started = (1..100).collect { handler.checkIfRunning() || handler.checkIfCompleted() }

        then:
        started.every { !it }
        handler.status == TaskStatus.SUBMITTED
        handler.task.error == null
        0 * handler.taskClient.getTaskStatus(*_)
    }

    def 'a task with no Fovus record should keep waiting while its job is active'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.RUNNING }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.NOT_FOUND }

        expect:
        !handler.checkIfRunning()
        !handler.checkIfCompleted()
        handler.status == TaskStatus.SUBMITTED
    }

    def 'a task should be followed by its task status once its job leaves the queue'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >>> [FovusJobStatus.CREATED, FovusJobStatus.RUNNING] }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.RUNNING }

        expect:
        !handler.checkIfRunning()
        handler.checkIfRunning()
        handler.status == TaskStatus.RUNNING
    }

    @Unroll
    def 'a task with no Fovus record should fail with the reason its job ended (#jobStatus)'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> jobStatus }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.NOT_FOUND }

        when:
        handler.checkIfRunning()
        def completed = handler.checkIfCompleted()

        then:
        completed
        handler.task.exitStatus == Integer.MAX_VALUE
        handler.task.error instanceof ProcessException
        handler.task.error.message.contains(reason)

        where:
        jobStatus                                       | reason
        FovusJobStatus.FAILED                           | 'failed'
        FovusJobStatus.TERMINATED                       | 'terminated'
        FovusJobStatus.WALLTIME_REACHED                 | 'walltime reached'
        FovusJobStatus.TERMINATED_INFRA                 | 'TERMINATED_INFRA'
        FovusJobStatus.POST_PROCESSING_FAILED           | 'POST_PROCESSING_FAILED'
        FovusJobStatus.COMPLETED                        | 'COMPLETED without an exit code'
    }

    def 'a task with no Fovus record should pass on its exit code once its job ended'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.COMPLETED }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.NOT_FOUND }
        workDir.resolve(TaskRun.CMD_EXIT).text = '0'

        when:
        handler.checkIfRunning()
        def completed = handler.checkIfCompleted()

        then:
        completed
        handler.task.exitStatus == 0
        handler.task.error == null
    }

    def 'a task should fail on its own, not abort the run, after 30 failed status lookups in a row'() {
        given:
        def handler = runningHandler(FovusTaskStatus.UNKNOWN)
        workDir.resolve(TaskRun.CMD_OUTFILE).text = 'task output'
        workDir.resolve(TaskRun.CMD_ERRFILE).text = 'task error'

        when:
        def completed = (1..30).collect { handler.checkIfCompleted() }

        then:
        completed[0..28].every { !it }
        completed[29]
        handler.task.exitStatus == Integer.MAX_VALUE
        handler.task.error instanceof ProcessException
        handler.task.error.message.contains('after 30 attempts')
        handler.task.stdout == 'task output'
        handler.task.stderr == 'task error'
    }

    def 'a task whose status cannot be read for too long should fail even with an exit code, as its outputs may still be uploading'() {
        given:
        def handler = runningHandler(FovusTaskStatus.UNKNOWN)
        workDir.resolve(TaskRun.CMD_EXIT).text = '0'

        when:
        def completed = (1..30).collect { handler.checkIfCompleted() }

        then:
        completed[29]
        handler.task.exitStatus == Integer.MAX_VALUE
        handler.task.error instanceof ProcessException
    }

    def 'an array task should fail on its own after 30 failed job status lookups in a row'() {
        given:
        def handler = newArrayHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.UNKNOWN }

        when:
        def completed = (1..30).collect { handler.checkIfRunning(); handler.checkIfCompleted() }

        then:
        completed[0..28].every { !it }
        completed[29]
        handler.task.error instanceof ProcessException
    }

    def 'a status lookup that succeeds should restart the count of failed lookups'() {
        given:
        def handler = newHandler()
        handler.status = TaskStatus.RUNNING
        handler.taskClient = Stub(FovusTaskClient) {
            getTaskStatus('job-1', _) >>> [FovusTaskStatus.UNKNOWN] * 29 + [FovusTaskStatus.RUNNING] + [FovusTaskStatus.UNKNOWN] * 29
        }

        when:
        def completed = (1..59).collect { handler.checkIfCompleted() }

        then:
        completed.every { !it }
        handler.task.error == null
    }

    def 'a queued task should keep waiting through failed lookups, and start once Fovus answers and the job leaves the queue'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) {
            getJobStatus('job-1') >>> [FovusJobStatus.UNKNOWN] * 29 + [FovusJobStatus.CREATED] +
                    [FovusJobStatus.UNKNOWN] * 29 + [FovusJobStatus.RUNNING]
        }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.RUNNING }

        when:
        def started = (1..59).collect { handler.checkIfRunning() || handler.checkIfCompleted() }

        then:
        started.every { !it }
        handler.status == TaskStatus.SUBMITTED
        handler.task.error == null

        and:
        handler.checkIfRunning()
        handler.status == TaskStatus.RUNNING
    }

    def 'a task whose job left the queue should fail on its own after 30 failed task lookups in a row'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.RUNNING }
        handler.taskClient = Stub(FovusTaskClient) { getTaskStatus('job-1', _) >> FovusTaskStatus.UNKNOWN }

        when:
        def completed = (1..30).collect { handler.checkIfRunning(); handler.checkIfCompleted() }

        then:
        completed[0..28].every { !it }
        completed[29]
        handler.task.error instanceof ProcessException
    }

    private static final String FASTQC = 'NFCORE_RNASEQ:RNASEQ:FASTQC'

    /** An executor whose pipeline is {@code p-1}, with a stand-in storage, so a handler can submit. */
    private FovusExecutor submittingExecutor() {
        final executor = newExecutor()
        executor.workDirStorage = Stub(WorkDirStorage) { remotePath(_) >> { Path path -> path } }
        return executor
    }

    private FovusTaskHandler handlerOf(TaskRun task, FovusExecutor executor) {
        final handler = new FovusTaskHandler(task, executor)
        handler.jobClient = Mock(FovusJobClient)
        return handler
    }

    def 'submit should send the fully qualified process name, not the job name, to job create'() {
        given:
        final executor = submittingExecutor()
        final processor = Stub(TaskProcessor) { getName() >> FASTQC }
        final task = new TaskRun(name: 'NFCORE_RNASEQ:RNASEQ:FASTQC (1)', workDir: workDir, processor: processor,
                config: new TaskConfig([ext: [jobConfigFile: newHandler().task.config.ext.jobConfigFile]]))
        final handler = handlerOf(task, executor)

        when:
        handler.submit()

        then:
        1 * handler.jobClient.createJob(_, _, 'p-1', _, _, false, FASTQC) >> 'job-1'
    }

    def 'submit should send the process name of an array job once, from its tasks'() {
        given:
        final executor = submittingExecutor()
        final child = newHandler()
        child.task.processor = Stub(TaskProcessor) { getName() >> FASTQC }
        final array = new TaskArrayRun(name: 'align', workDir: workDir.resolve('ab').resolve('array'),
                processor: Stub(TaskProcessor), config: new TaskConfig([:]), children: [child])
        final handler = handlerOf(array, executor)

        when:
        handler.submit()

        then:
        1 * handler.jobClient.createJob(_, _, 'p-1', _, _, true, FASTQC) >> 'job-1'
    }

    def 'a task with no benchmark anywhere should never send a Default benchmark to the CLI'() {
        given:
        final defaultConfig = workDir.resolve('default_config.json')
        defaultConfig.text = '''{
            "benchmark": "Default CPU",
            "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
            "constraints": {"jobConstraints": {}, "taskConstraints": {}},
            "objective": {},
            "workload": {}
        }'''
        final argumentLog = workDir.resolve('arguments.log')
        final fakeCli = workDir.resolve('fake-fovus')
        fakeCli.text = "#!/bin/sh\nfor argument in \"\$@\"; do echo \"\$argument\" >> '${argumentLog}'; done\ncat '${defaultConfig}'\n"
        fakeCli.toFile().setExecutable(true)
        final executor = submittingExecutor()
        executor.fovusConfig = new FovusConfig([pipelineName: 'test', cliPath: fakeCli.toString()])
        final task = new TaskRun(name: 'NFCORE_RNASEQ:RNASEQ:FASTQC (1)', workDir: workDir,
                processor: Stub(TaskProcessor) { getName() >> FASTQC }, config: new TaskConfig([:]))

        when:
        new FovusTaskHandler(task, executor)

        then:
        final arguments = argumentLog.readLines()
        arguments.containsAll(['get-default-config', '--pipeline-id', 'p-1', '--process', FASTQC])
        arguments.every { !it.startsWith('Default') }
        !arguments.contains('--benchmarking-profile-name')
    }

    def 'submit should pass no Default benchmark to job create when the task names none'() {
        given:
        final executor = submittingExecutor()
        final task = new TaskRun(name: 'NFCORE_RNASEQ:RNASEQ:FASTQC (1)', workDir: workDir,
                processor: Stub(TaskProcessor) { getName() >> FASTQC },
                config: new TaskConfig([ext: [jobConfigFile: newHandler().task.config.ext.jobConfigFile]]))
        final handler = handlerOf(task, executor)
        List createJobArguments = []

        when:
        handler.submit()

        then:
        1 * handler.jobClient.createJob(*_) >> { arguments -> createJobArguments = arguments; 'job-1' }
        createJobArguments.every { !(it instanceof String) || !it.startsWith('Default') }
    }

    def 'a queued task should fail on its own after 30 failed job status lookups in a row'() {
        given:
        def handler = newHandler()
        handler.jobClient = Stub(FovusJobClient) { getJobStatus('job-1') >> FovusJobStatus.UNKNOWN }

        when:
        def completed = (1..30).collect { handler.checkIfRunning(); handler.checkIfCompleted() }

        then:
        completed[0..28].every { !it }
        completed[29]
        handler.task.error instanceof ProcessException
    }
}
