package fovus.plugin.task

import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import fovus.plugin.FovusConfig
import fovus.plugin.FovusStatus
import fovus.plugin.FovusUtil

/**
 * Client for interacting with Fovus Task
 */
@CompileStatic
@Slf4j
class FovusTaskClient {
    private FovusConfig config

    FovusTaskClient(FovusConfig config) {
        this.config = config
    }

    /**
     * The status of a task, NOT_FOUND when Fovus has no record of it (yet), or UNKNOWN when the lookup failed.
     * Never throws: a failed lookup must not abort the pipeline.
     */
    FovusTaskStatus getTaskStatus(String jobId, String taskName) {
        def command = [config.getCliPath(), 'task', 'list', '--job-id', jobId, '--task-names', taskName]
        try {
            def result = FovusUtil.executeCommand(command, config.cliEnv())
            if (result.exitCode != 0) {
                log.warn "[FOVUS] Unable to get the status of task ${taskName} of job ${jobId}: ${config.redactSecret(result.error)}"
                return FovusTaskStatus.UNKNOWN
            }

            // The CLI prints the tasks as a JSON array, possibly after other text
            def matcher = (result.output =~ /(?s)\[.*]/)
            if (!matcher.find()) {
                log.warn "[FOVUS] Unable to get the status of task ${taskName} of job ${jobId}: no task list in the CLI output"
                return FovusTaskStatus.UNKNOWN
            }
            def tasks = (List<Map<String, Object>>) new JsonSlurper().parseText(matcher.group(0))
            if (tasks.isEmpty()) {
                return FovusTaskStatus.NOT_FOUND
            }
            def taskStatus = tasks[0].get("status") as String

            log.trace "[FOVUS] Job Id: ${jobId}, task status: ${taskStatus}"

            switch (taskStatus) {
                case 'Pending':
                    return FovusTaskStatus.CREATED
                case 'Completed':
                    return FovusTaskStatus.COMPLETED
                case 'Failed':
                    return FovusTaskStatus.FAILED
                case 'Running':
                    return FovusTaskStatus.RUNNING
                case 'Requeued':
                    return FovusTaskStatus.REQUEUED
                case 'Terminated':
                    return FovusTaskStatus.TERMINATED
                case 'Terminating':
                    return FovusTaskStatus.TERMINATING
                case 'Uncompleted':
                    return FovusTaskStatus.UNCOMPLETE
                case 'Walltime Reached':
                    return FovusTaskStatus.WALLTIME_REACHED
                default:
                    log.warn "[FOVUS] Unknown status of task ${taskName} of job ${jobId}: ${taskStatus}"
                    return FovusTaskStatus.UNKNOWN
            }
        } catch (Exception e) {
            log.warn "[FOVUS] Unable to get the status of task ${taskName} of job ${jobId}: ${config.redactSecret(e.message)}"
            return FovusTaskStatus.UNKNOWN
        }
    }
}


enum FovusTaskStatus implements FovusStatus {
    CREATED,
    COMPLETED,
    FAILED,
    REQUEUED,
    RUNNING,
    TERMINATED,
    TERMINATING,
    UNCOMPLETE,
    WALLTIME_REACHED,
    NOT_FOUND,
    UNKNOWN;

    boolean isUnknown() {
        return this == UNKNOWN
    }

    boolean hasStarted() {
        return this in [CREATED, RUNNING, REQUEUED] || hasEnded()
    }

    boolean hasEnded() {
        return this in [COMPLETED, FAILED, WALLTIME_REACHED, TERMINATED, UNCOMPLETE]
    }
}
