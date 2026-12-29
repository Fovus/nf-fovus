package fovus.plugin.job

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import fovus.plugin.CliExecutionResult
import fovus.plugin.FovusConfig
import fovus.plugin.FovusStatus
import fovus.plugin.FovusUtil
import java.util.concurrent.ConcurrentHashMap

/**
 * Client for executing Fovus CLI commands
 */
@CompileStatic
@Slf4j
class FovusJobClient {
    private FovusConfig config
    private FovusJobConfig jobConfig
    private static final Map<String, Map> jobConfigCache = new ConcurrentHashMap<>()
    private static final long TTL_MS = 10 * 60 * 1000
    private static final String ANSI_COLOR = /\u001B\[[0-9;]*m/

    FovusJobClient(FovusConfig config, FovusJobConfig jobConfig) {
        this.config = config
        this.jobConfig = jobConfig
    }

    FovusJobClient(FovusConfig config) {
        this.config = config
    }

    void setJobConfig(FovusJobConfig jobConfig) {
        this.jobConfig = jobConfig
    }

    String createJob(String jobConfigFilePath, String jobDirectory, String pipelineId, List<String> includeList,
                     String jobName = null, isArrayJob = false, String processName = null) {
        def command = [config.getCliPath(), '--silence', '--nextflow', 'job', 'create', jobConfigFilePath, jobDirectory]

        if(pipelineId){
            command << "--pipeline-id"
            command << pipelineId

            // The CLI rejects --process without --pipeline-id
            if (processName) {
                command << "--process"
                command << processName
            }
        }

        if (jobName) {
            command << "--job-name"
            command << jobName
        }

        if (includeList.size() > 0) {
            command << "--include-paths"
            command << includeList.join(",")
        }

        if (config.projectName != null && config.projectName != "") {
            command << "--project-name"
            command << config.projectName
        }

        def result = runCli(command, config.cliEnv())


        if (result.exitCode != 0) {
            throw new RuntimeException("Failed to create Fovus job: " +
                    "${config.redactSecret(result.error)}")
        }

        // Get the Job ID (the last line of the output)
        def jobId = result.output.trim().split('\n')[-1]
        log.trace"[FOVUS] Job created with ID: ${jobId}"

        return jobId
    }

    /**
     * The status of a job, or UNKNOWN when the lookup failed. Never throws: a failed lookup must not abort the
     * pipeline.
     */
    FovusJobStatus getJobStatus(String jobId) {
        def command = [config.getCliPath(), 'job', 'status', '--job-id', jobId]
        def result
        try {
            result = FovusUtil.executeCommand(command, config.cliEnv())
        } catch (Exception e) {
            log.warn "[FOVUS] Unable to get the status of job ${jobId}: ${config.redactSecret(e.message)}"
            return FovusJobStatus.UNKNOWN
        }
        if (result.exitCode != 0) {
            log.warn "[FOVUS] Unable to get the status of job ${jobId}: ${config.redactSecret(result.error)}"
            return FovusJobStatus.UNKNOWN
        }

        def jobStatus = result.output.trim().split('\n')[-1]
        log.trace"[FOVUS] Job Id: ${jobId}, status: ${jobStatus}"

        switch (jobStatus) {
            case 'Created':
                return FovusJobStatus.CREATED
            case 'Completed':
                return FovusJobStatus.COMPLETED
            case 'Failed':
                return FovusJobStatus.FAILED
            case 'Pending':
                return FovusJobStatus.PENDING
            case 'Running':
                return FovusJobStatus.RUNNING
            case 'Requeued':
                return FovusJobStatus.REQUEUED
            case 'Terminated':
                return FovusJobStatus.TERMINATED
            case 'Terminating':
                return FovusJobStatus.TERMINATING
            case 'Walltime Reached':
                return FovusJobStatus.WALLTIME_REACHED
            case 'Provisioning Infrastructure':
                return FovusJobStatus.PROVISIONING_INFRASTRUCTURE
            case 'Cloud Strategy Optimization':
                return FovusJobStatus.CLOUD_STRATEGY_OPTIMIZATION
            case 'Waiting':
            case 'Waiting For License':
                return FovusJobStatus.WAITING
            case 'Scheduled':
                return FovusJobStatus.SCHEDULED
            case 'Post Processing Running':
                return FovusJobStatus.POST_PROCESSING_RUNNING
            case 'Infrastructure Terminated':
                return FovusJobStatus.TERMINATED_INFRA
            case 'Terminate Failed':
                return FovusJobStatus.TERMINATE_FAILED
            case 'License Timeout':
                return FovusJobStatus.TIMEOUT
            case 'Post Processing Failed':
                return FovusJobStatus.POST_PROCESSING_FAILED
            case 'Post Processing Walltime Reached':
                return FovusJobStatus.POST_PROCESSING_WALLTIME_REACHED
            default:
                log.warn "[FOVUS] Unknown status of job ${jobId}: ${jobStatus}"
                return FovusJobStatus.UNKNOWN
        }
    }

    public void downloadJobOutputs(String jobDirectoryPath, String jobId) {
        def downloadJobCommand = [config.getCliPath(), 'job', 'download', jobDirectoryPath, '--job-id', jobId]

        log.trace"[FOVUS] Download job outputs"
        def result = FovusUtil.executeCommand(downloadJobCommand, config.cliEnv())

        if (result.exitCode != 0) {
            throw new RuntimeException("Failed to download Fovus job outputs: " +
                    "${config.redactSecret(result.error)}")
        }
    }

    public void terminateJob(String jobId) {
        def command = [config.getCliPath(), 'job', 'terminate', '--job-id', jobId]
        def result = FovusUtil.executeCommand(command, config.cliEnv())

        if (result.exitCode != 0) {
            throw new RuntimeException("Failed to terminate Fovus job: " +
                    "${config.redactSecret(result.error)}")
        }
    }

    protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
        return FovusUtil.executeCommand(command, env)
    }

    /**
     * The job settings of a preset. {@code get-default-config} ignores a preset, and {@code job create} does not find
     * the preset of a process benchmark by name, so the plugin reads the settings itself.
     *
     * @throws RuntimeException with the message of the CLI when the preset cannot be read
     */
    String getPresetJobConfig(String benchmark, String preset) {
        final cacheKey = ['preset', benchmark, preset].toString()
        final cached = jobConfigCache.get(cacheKey)
        if (cached != null && System.currentTimeMillis() - (long) cached.timestamp < TTL_MS) {
            return (String) cached.output
        }

        final result = runCli([config.getCliPath(), '--silence', 'benchmark', 'preset', 'print',
                               '--benchmark', benchmark, '--preset', preset], config.cliEnv())
        if (result.exitCode != 0) {
            final error = config.redactSecret(result.error ?: '').replaceAll(ANSI_COLOR, '').split('Error: ').last().trim()
            throw new RuntimeException("[FOVUS] Cannot read the preset ${preset} of benchmark ${benchmark}: ${error}")
        }
        jobConfigCache.put(cacheKey, [output: result.output, timestamp: System.currentTimeMillis()])
        return result.output
    }

    /**
     * The default job config Fovus resolves for a benchmark name, or, with no name, for the process of a pipeline.
     * The CLI rejects a process without a pipeline ID, so the process is sent only with one.
     */
    String getDefaultJobConfig(String benchmarkingProfileName, String pipelineId, String processName) {
        long currentTime = System.currentTimeMillis()
        final cacheKey = [benchmarkingProfileName, pipelineId, processName].toString()

        // 1. Check if the result exists and is still valid (within TTL)
        if (jobConfigCache.containsKey(cacheKey)) {
            // Explicitly define the map to help the static type checker
            Map entry = (Map) jobConfigCache.get(cacheKey)

            // Cast timestamp to long specifically
            long entryTime = (long) entry.timestamp

            if ((currentTime - entryTime) < TTL_MS) {
                log.trace "[FOVUS] Returning cached config for: ${cacheKey}"
                return (String) entry.output
            } else {
                log.trace "[FOVUS] Cache expired for: ${cacheKey}. Re-fetching..."
                jobConfigCache.remove(cacheKey)
            }
        }

        // 2. Execute the actual command if no valid cache exists
        List<String> command = [config.getCliPath(), 'job', 'get-default-config']
        if (benchmarkingProfileName) {
            command << '--benchmarking-profile-name' << benchmarkingProfileName
        }
        if (pipelineId) {
            command << '--pipeline-id' << pipelineId
            if (processName) {
                command << '--process' << processName
            }
        }
        def result = runCli(command, config.cliEnv())

        log.trace "[FOVUS] getDefaultJobConfig with exit code: ${result.exitCode}"
        if (result.exitCode != 0) {
            log.trace "[FOVUS] Command error: ${config.redactSecret(result.error)}"
            return null
        }

        // 3. Save to cache before returning
        jobConfigCache.put(cacheKey, [
                output: result.output,
                timestamp: currentTime
        ])

        return result.output
    }
}

enum FovusJobStatus implements FovusStatus {
    CREATED,
    COMPLETED,
    PENDING,
    FAILED,
    REQUEUED,
    RUNNING,
    TERMINATED,
    TERMINATING,
    WALLTIME_REACHED,
    PROVISIONING_INFRASTRUCTURE,
    CLOUD_STRATEGY_OPTIMIZATION,
    WAITING,
    TERMINATED_INFRA,
    TERMINATE_FAILED,
    TIMEOUT,
    SCHEDULED,
    POST_PROCESSING_RUNNING,
    POST_PROCESSING_FAILED,
    POST_PROCESSING_WALLTIME_REACHED,
    UNKNOWN;

    boolean isUnknown() {
        return this == UNKNOWN
    }

    boolean hasStarted() {
        return this in [CREATED, PENDING, PROVISIONING_INFRASTRUCTURE, RUNNING, REQUEUED] || hasEnded()
    }

    boolean hasEnded() {
        return this in [COMPLETED, FAILED, WALLTIME_REACHED, TERMINATED, TERMINATED_INFRA, TERMINATE_FAILED, TIMEOUT,
                        POST_PROCESSING_FAILED, POST_PROCESSING_WALLTIME_REACHED]
    }
}