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

    private List<FovusJobStatus> RUNNING_JOB_STATUSES = [
            FovusJobStatus.PENDING,
            FovusJobStatus.PROVISIONING_INFRASTRUCTURE,
            FovusJobStatus.CREATED,
            FovusJobStatus.RUNNING,
            FovusJobStatus.REQUEUED,
    ]

    private List<FovusJobStatus> COMPLETED_JOB_STATUSES = [
            FovusJobStatus.COMPLETED,
            FovusJobStatus.FAILED,
            FovusJobStatus.WALLTIME_REACHED,
            FovusJobStatus.TERMINATED,
            FovusJobStatus.TERMINATED_INFRA,
            FovusJobStatus.TERMINATE_FAILED,
            FovusJobStatus.TIMEOUT,
            FovusJobStatus.POST_PROCESSING_FAILED,
            FovusJobStatus.POST_PROCESSING_WALLTIME_REACHED
    ]

    private List<FovusTaskStatus> RUNNING_RUN_STATUSES = [
            FovusTaskStatus.CREATED,
            FovusTaskStatus.RUNNING,
            FovusTaskStatus.REQUEUED,
    ]

    private List<FovusTaskStatus> COMPLETED_RUN_STATUSES = [
            FovusTaskStatus.COMPLETED,
            FovusTaskStatus.FAILED,
            FovusTaskStatus.WALLTIME_REACHED,
            FovusTaskStatus.TERMINATED,
            FovusTaskStatus.UNCOMPLETE
    ]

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
            this.jobConfig = new FovusJobConfig(this.jobClient, task)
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

        final fovusStatus = lookUpFovusStatus()
        // Include ended statuses for very quick tasks that completed before running status is detected
        final isRunning = fovusStatus in RUNNING_RUN_STATUSES || fovusStatus in RUNNING_JOB_STATUSES ||
                hasEnded(fovusStatus)

        if (isRunning) {
            status = TaskStatus.RUNNING
        }

        return isRunning
    }

    /**
     * The Fovus status of this task (its job status for an array task), null when there is nothing to act on yet,
     * or UNKNOWN once {@link #MAX_FAILED_STATUS_LOOKUPS} lookups in a row have failed.
     */
    private Object lookUpFovusStatus() {
        final fovusStatus = lookUpFovusStatusOnce()
        final failed = fovusStatus == FovusTaskStatus.UNKNOWN || fovusStatus == FovusJobStatus.UNKNOWN
        failedStatusLookups = failed ? failedStatusLookups + 1 : 0

        if (!failed) {
            return fovusStatus
        }
        return failedStatusLookups >= MAX_FAILED_STATUS_LOOKUPS ? FovusTaskStatus.UNKNOWN : null
    }

    /** Whether the task has ended, or its status could not be read for too long so it must fail */
    private boolean hasEnded(Object fovusStatus) {
        return fovusStatus in COMPLETED_RUN_STATUSES || fovusStatus in COMPLETED_JOB_STATUSES ||
                fovusStatus == FovusTaskStatus.UNKNOWN
    }

    /** One status lookup: a Fovus status, null when there is nothing to act on yet, or UNKNOWN when it failed */
    private Object lookUpFovusStatusOnce() {
        if (task instanceof TaskArrayRun) {
            return jobClient.getJobStatus(jobId)
        }

        FovusJobStatus jobStatus = null
        if (isSubmitted()) {
            // A queued job stays Created, and Fovus writes its task record only once the job leaves the queue
            jobStatus = jobClient.getJobStatus(jobId)
            if (jobStatus == FovusJobStatus.CREATED) {
                return null
            }
            if (jobStatus == FovusJobStatus.UNKNOWN) {
                return jobStatus
            }
        }

        final taskName = task.workDirStr.split("/")[-1]
        final taskStatus = taskClient.getTaskStatus(jobId, taskName)
        if (taskStatus != FovusTaskStatus.NOT_FOUND) {
            return taskStatus
        }

        // No task record although the job left the queue: finish the task once its job ended, else wait
        jobStatus = jobStatus ?: jobClient.getJobStatus(jobId)
        return jobStatus in COMPLETED_JOB_STATUSES || jobStatus == FovusJobStatus.UNKNOWN ? jobStatus : null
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

        final taskStatus = lookUpFovusStatus()
        if (!hasEnded(taskStatus)) {
            return false
        }

        // Fovus uploads the exit file with the task outputs, so it is trusted only once Fovus reports the task ended
        final exitStatus = taskStatus == FovusTaskStatus.UNKNOWN ? Integer.MAX_VALUE : exitStatusReader.read(exitFile, task.workDir)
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
            switch (taskStatus) {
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
                case FovusTaskStatus.UNKNOWN:
                    task.error = new ProcessException("Unable to get the Fovus status of job ${jobId} after ${failedStatusLookups} attempts in a row (see the Nextflow log)")
                    break
            }

            if (!task.error && exitStatusReader.failure) {
                task.error = new ProcessException("Unable to read the task results from Fovus storage: ${exitStatusReader.failure.message}")
            }
            if (!task.error && taskStatus in COMPLETED_JOB_STATUSES) {
                task.error = new ProcessException("Job ${jobId} ended with status ${taskStatus} without an exit code")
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

        jobId = jobClient.createJob(jobConfigFilePath, jobDirectory, pipelineId, includeList, jobConfig.jobName, isTaskArrayRun)
        updateStatus(jobId)

        executor.jobIdMap.put(task.workDir.toString(), jobId);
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
