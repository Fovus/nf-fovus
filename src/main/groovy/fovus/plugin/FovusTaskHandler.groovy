package fovus.plugin

import fovus.plugin.job.ContainerizedEnvironment
import fovus.plugin.util.PublishDirResolver
import groovy.util.logging.Slf4j
import nextflow.container.DockerConfig
import nextflow.exception.ProcessException
import nextflow.executor.BashWrapperBuilder
import fovus.plugin.job.FovusJobClient
import fovus.plugin.job.FovusJobConfig
import fovus.plugin.job.FovusJobStatus
import fovus.plugin.task.FovusTaskClient
import fovus.plugin.task.FovusTaskStatus
import nextflow.processor.TaskArrayRun
import nextflow.processor.TaskHandler
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption

import static nextflow.processor.TaskStatus.*

/**
 * Implements a task handler for Fovus jobs
 */
@Slf4j
class FovusTaskHandler extends TaskHandler {
    private final Path exitFile

    private final Path wrapperFile

    private final Path outputFile

    private final Path errorFile

    private final Path logFile

    private final Path scriptFile

    private final Path inputFile

    private final Path traceFile

    private FovusExecutor executor

    protected volatile String jobId;

    protected FovusJobConfig jobConfig;

    protected FovusJobClient jobClient;
    protected FovusTaskClient taskClient;

    private final ExitStatusReader exitStatusReader = new ExitStatusReader()

    /** Failed status lookups in a row (about 5 minutes at the 10 s poll) after which the task fails */
    final static int MAX_FAILED_STATUS_LOOKUPS = 30

    private int failedStatusLookups = 0

    final static FOVUS_JOB_CONFIG_FOLDER = "./work/.nextflow/fovus/job_config"

    FovusJobConfig getJobConfig() {
        return this.jobConfig
    }

    FovusTaskHandler(TaskRun task, FovusExecutor executor) {
        super(task)
        this.executor = executor
        this.logFile = task.workDir.resolve(TaskRun.CMD_LOG)
        this.scriptFile = task.workDir.resolve(TaskRun.CMD_SCRIPT)
        this.inputFile = task.workDir.resolve(TaskRun.CMD_INFILE)
        this.outputFile = task.workDir.resolve(TaskRun.CMD_OUTFILE)
        this.errorFile = task.workDir.resolve(TaskRun.CMD_ERRFILE)
        this.exitFile = task.workDir.resolve(TaskRun.CMD_EXIT)
        this.wrapperFile = task.workDir.resolve(TaskRun.CMD_RUN)
        this.traceFile = task.workDir.resolve(TaskRun.CMD_TRACE)

        this.jobClient = new FovusJobClient(executor.fovusConfig)
        this.taskClient = new FovusTaskClient(executor.fovusConfig)

        if (task instanceof TaskArrayRun) {
            def children = task.getChildren() as List<FovusTaskHandler>;
            def firstTask = children.first();
            this.jobConfig = firstTask.getJobConfig();
        } else {
            this.jobConfig = new FovusJobConfig(this.jobClient, task,
                    executor.pipelineClient.getPipeline().getPipelineId(), processName())
        }

        this.jobClient.setJobConfig(this.jobConfig)
    }

    /**
     * {@inheritDoc}
     */
    @Override
    boolean checkIfRunning() {
        if (!jobId || !isSubmitted()) {
            return false
        }

        // An ended task, or one whose status cannot be read, is marked running too, so checkIfCompleted finishes it in
        // the same poll. This also catches very quick tasks that ended before they were seen running.
        final isRunning = resolveTaskProgress().stage != TaskProgress.Stage.WAITING

        if (isRunning) {
            status = TaskStatus.RUNNING
        }

        return isRunning
    }

    /**
     * What this poll of Fovus means for the task. A failed lookup means waiting, until
     * {@link #MAX_FAILED_STATUS_LOOKUPS} failed lookups in a row make the task UNREADABLE.
     */
    private TaskProgress resolveTaskProgress() {
        final fovusStatus = lookUpFovusStatusOnce()
        failedStatusLookups = fovusStatus.isUnknown() ? failedStatusLookups + 1 : 0

        if (failedStatusLookups >= MAX_FAILED_STATUS_LOOKUPS) {
            return new TaskProgress(TaskProgress.Stage.UNREADABLE, fovusStatus)
        }
        if (fovusStatus.hasEnded()) {
            return new TaskProgress(TaskProgress.Stage.ENDED, fovusStatus)
        }
        if (fovusStatus.hasStarted()) {
            return new TaskProgress(TaskProgress.Stage.STARTED, fovusStatus)
        }
        return new TaskProgress(TaskProgress.Stage.WAITING, fovusStatus)
    }

    /**
     * The Fovus status of this task from one round of Fovus CLI calls: its task status, or its job status for an
     * array task and for a task with no Fovus record whose job has ended. UNKNOWN when a lookup failed.
     */
    private FovusStatus lookUpFovusStatusOnce() {
        if (task instanceof TaskArrayRun) {
            return jobClient.getJobStatus(jobId)
        }

        FovusJobStatus jobStatus = null
        if (isSubmitted()) {
            // A queued job stays Created, and Fovus writes its task record only once the job leaves the queue
            jobStatus = jobClient.getJobStatus(jobId)
            if (jobStatus == FovusJobStatus.CREATED) {
                return FovusTaskStatus.NOT_FOUND
            }
            if (jobStatus.isUnknown()) {
                return jobStatus
            }
        }

        final taskName = task.workDirStr.split("/")[-1]
        final taskStatus = taskClient.getTaskStatus(jobId, taskName)
        if (taskStatus != FovusTaskStatus.NOT_FOUND) {
            return taskStatus
        }

        // No task record although the job left the queue: the job tells whether the task ended
        jobStatus = jobStatus ?: jobClient.getJobStatus(jobId)
        return jobStatus.hasEnded() || jobStatus.isUnknown() ? jobStatus : taskStatus
    }


    @Override
    boolean checkIfCompleted() {
        assert jobId

        if (isCompleted()) {
            return true
        }

        if (!isRunning()) {
            return false
        }

        final progress = resolveTaskProgress()
        if (progress.stage == TaskProgress.Stage.UNREADABLE) {
            // Fovus uploads the exit file with the task outputs, so it is trusted only once Fovus reports the task ended
            task.stdout = outputFile
            task.stderr = errorFile
            task.exitStatus = Integer.MAX_VALUE
            task.error = new ProcessException("Unable to get the Fovus status of job ${jobId} after ${failedStatusLookups} attempts in a row (see the Nextflow log)")
            status = TaskStatus.COMPLETED
            return true
        }
        if (progress.stage != TaskProgress.Stage.ENDED) {
            return false
        }

        final exitStatus = exitStatusReader.read(exitFile, task.workDir)
        if (exitStatus == null) {
            // A temporary Fovus storage error (direct mode): check again on the next poll
            return false
        }

        task.stdout = outputFile
        task.stderr = errorFile

        task.exitStatus = exitStatus

        // As with Nextflow's own executors, the exit status alone decides whether the task succeeded, so a
        // process's errorStrategy sees the same result here as anywhere else. The Fovus status only explains
        // an exit status that is missing.
        if (exitStatus == Integer.MAX_VALUE) {
            final fovusStatus = progress.fovusStatus
            switch (fovusStatus) {
                case FovusJobStatus.FAILED:
                case FovusTaskStatus.FAILED:
                    task.error = new ProcessException("Job ${jobId} failed")
                    break
                case FovusJobStatus.WALLTIME_REACHED:
                case FovusTaskStatus.WALLTIME_REACHED:
                    task.error = new ProcessException("Job ${jobId} walltime reached")
                    break;
                case FovusJobStatus.TERMINATED:
                case FovusTaskStatus.TERMINATED:
                    task.error = new ProcessException("Job ${jobId} terminated")
                    break
                case FovusTaskStatus.UNCOMPLETE:
                    task.error = new ProcessException("Job ${jobId} uncomplete")
                    break
            }

            if (!task.error && exitStatusReader.failure) {
                task.error = new ProcessException("Unable to read the task results from Fovus storage: ${exitStatusReader.failure.message}")
            }
            if (!task.error && fovusStatus instanceof FovusJobStatus) {
                task.error = new ProcessException("Job ${jobId} ended with status ${fovusStatus} without an exit code")
            }
        }

        status = TaskStatus.COMPLETED
        return true
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void killTask() {
        assert jobId

        // Job deletion will be handled by backend
        log.debug "[FOVUS] Terminated job > $task"
    }

    @Override
    void prepareLauncher() {
        createTaskWrapper().build()
    }

    protected BashWrapperBuilder createTaskWrapper() {
        final isMemoryCheckpointingEnabled = jobConfig.constraints.jobConstraints.isMemoryCheckpointingEnabled;
        final isContainerizedWorkload = jobConfig.environment instanceof ContainerizedEnvironment;
        final isDockerUsed = task.containerConfig.engine === 'docker' && task.containerConfig instanceof DockerConfig;
        final isMemoryCheckpointCompatible = isMemoryCheckpointingEnabled && isContainerizedWorkload && isDockerUsed;

        if (isContainerizedWorkload && isDockerUsed) {
            log.debug "[FOVUS] Docker is used for the workload. Adding Fovus Docker options..."
            def fovusDockerOptions = [
                    "--env-file /compute_workspace/.fovus_env",
                    "-v /fovus-fs:/fovus-fs",
                    "-v \$PWD:\$PWD",
                    "-v /fovus-storage:/fovus-storage",
                    "-v /fovus/archive:/fovus/archive",
                    "--memory \${FovusOptVcpuMem}g",
            ];

            if (isMemoryCheckpointCompatible) {
                log.debug "[FOVUS] Memory checkpointing is enabled. Adding Fovus Memory checkpointing options..."
                fovusDockerOptions += [
                        "--privileged",
                        "--cap-add=SYS_PTRACE",
                        "--init",
                        "--security-opt seccomp=unconfined",
                        "--detach", // Run in background
                        "-v fovus-libs:/opt/fovus-libs",
                        "-v \$PWD/.fovus-tmp:/tmp",
                        "--cgroupns=private" // Use an isolated cgroup namespace inside the container
                ];
            }

            def currentDockerOptions = task.config.getContainerOptions() ?: "";
            def optionsToAdd = fovusDockerOptions.findAll { !currentDockerOptions.contains(it) }.join(" ");
            task.config.setProperty("containerOptions", currentDockerOptions + " " + optionsToAdd);
        }

        return new FovusScriptLauncher(task.toTaskBean(), executor, jobConfig, isMemoryCheckpointCompatible)
    }

    @Override
    void submit() {
        final PublishDirResolver resolver = PublishDirResolver.getInstance()
        if (resolver) {
            try {
                resolver.resolve(task.config)
            } catch (Exception e) {
                throw new ProcessException("Failed to resolve publishDir: " + e.message, e)
            }
        }

        def runCommand
        final isTaskArrayRun = task instanceof TaskArrayRun

        if (isTaskArrayRun) {
            prepareArrayTasks(task as TaskArrayRun)
            runCommand = "./run.sh"
        } else {
            final remoteRunScript = executor.getRemotePath(wrapperFile)
            final remoteWorkDir = remoteRunScript.getParent()
            runCommand = """
ln -s ${remoteWorkDir}/${TaskRun.CMD_RUN} ${TaskRun.CMD_RUN}
ln -s ${remoteWorkDir}/${TaskRun.CMD_SCRIPT} ${TaskRun.CMD_SCRIPT}
ln -s ${remoteWorkDir}/${FovusScriptLauncher.CMD_FOVUS_ENV} ${FovusScriptLauncher.CMD_FOVUS_ENV}
./${TaskRun.CMD_RUN}
"""
        }
        jobConfig.setRunCommand(runCommand)

        // Save to config to JSON
        final jobConfigFolder = new File(FOVUS_JOB_CONFIG_FOLDER)
        if (!jobConfigFolder.exists()) {
            jobConfigFolder.mkdirs()
        }

        final jobConfigFile = File.createTempFile("${jobConfig.jobName}_", ".json", new File(FOVUS_JOB_CONFIG_FOLDER))
        final jobConfigFilePath = jobConfig.toJson(jobConfigFile.toPath())

        def jobDirectory = task.workDir.getParent().toString();

        if (isTaskArrayRun) {
            // For array task, the job directory is the pipelines/<pipelineId>
            jobDirectory = task.workDir.getParent().getParent().toString();
        }
        List<String> includeList = []
        if (isTaskArrayRun) {
            for (TaskHandler taskHandler : (task as TaskArrayRun).getChildren()) {
                log.debug "[FOVUS] List of directory > ${taskHandler.getTask().workDir.toString()}"
                final pathParts = taskHandler.getTask().workDir.toString().tokenize("/")
                // Get the last 2 parts and join with "/" (eg, ab/123)
                final includePath = pathParts[-2..-1].join("/")
                includeList.add("${includePath}/");
            }
        } else {
            includeList.add("${this.getTask().workDir.toString().tokenize("/")[-1]}/");
        }

        log.debug "[FOVUS] Submitting job > $task"
        def pipelineId = this.executor.pipelineClient.getPipeline().getPipelineId();

        jobId = jobClient.createJob(jobConfigFilePath, jobDirectory, pipelineId, includeList, jobConfig.jobName,
                                    isTaskArrayRun, processName())
        updateStatus(jobId)

        executor.jobIdMap.put(task.workDir.toString(), jobId);
    }

    /** The fully qualified Nextflow process name; an array job takes it from its first task. */
    private String processName() {
        if (task instanceof TaskArrayRun) {
            return (task as TaskArrayRun).getChildren().first().getTask().processor?.name
        }
        return task.processor?.name
    }

    protected void updateStatus(String jobId) {
        if (task instanceof TaskArrayRun) {
            // update status for children tasks
            for (int i = 0; i < task.children.size(); i++) {
                final handler = task.children[i] as FovusTaskHandler
                //TODO: pass task id after adding check task status endpoint
                handler.updateStatus(jobId)
            }
        } else {
            this.jobId = jobId
            this.status = TaskStatus.SUBMITTED
        }
    }

    boolean isNew() { return status == NEW }

    boolean isSubmitted() { return status == SUBMITTED }

    boolean isRunning() { return status == RUNNING }

    boolean isCompleted() { return status == COMPLETED }

    boolean isActive() { status == SUBMITTED || status == RUNNING }

    protected String normalizeJobName(String name) {
        def result = name.replaceAll(' ', '_').replaceAll(/[^a-zA-Z0-9_-]/, '')
        result.size() > 128 ? result.substring(0, 128) : result
    }

    protected String getJobName(TaskRun task) {
        final result = prependWorkflowPrefix(task.name, environment)
        return normalizeJobName(result)
    }

    private void prepareArrayTasks(TaskArrayRun task) {
        task.children.eachWithIndex { handler, int i ->
            handler = handler as FovusTaskHandler
            def taskFolder = handler.task.workDir
            log.trace "[FOVUS] Preparing run.sh script for ${task.name} at ${taskFolder}"

            final remoteTaskWorkDir = executor.getRemotePath(handler.getTask().workDir.toAbsolutePath())
            final runScript = """
            #!/bin/bash
            ln -s "${remoteTaskWorkDir}/${TaskRun.CMD_RUN}" "${TaskRun.CMD_RUN}"
            ln -s "${remoteTaskWorkDir}/${TaskRun.CMD_SCRIPT}" "${TaskRun.CMD_SCRIPT}"
            ln -s "${remoteTaskWorkDir}/${FovusScriptLauncher.CMD_FOVUS_ENV}" "${FovusScriptLauncher.CMD_FOVUS_ENV}"
            ./${TaskRun.CMD_RUN}
            """.stripIndent().leftTrim()

            // Save script as run.sh
            final runScriptPath = taskFolder.resolve("run.sh")
            Files.write(
                    runScriptPath,
                    runScript.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE
            )
        }
    }
}
