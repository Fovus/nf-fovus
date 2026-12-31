package fovus.plugin

import groovy.transform.CompileStatic

/** What one poll of Fovus means for a Nextflow task */
@CompileStatic
class TaskProgress {

    enum Stage {
        /** Nothing to act on yet: the job is queued, the task has no record yet, or a status lookup failed */
        WAITING,
        /** Pending or running on Fovus */
        STARTED,
        /** Ended on Fovus: the exit file decides the result */
        ENDED,
        /** Status lookups failed too many times in a row: the task fails */
        UNREADABLE
    }

    final Stage stage

    /** The Fovus status this stage comes from */
    final FovusStatus fovusStatus

    TaskProgress(Stage stage, FovusStatus fovusStatus) {
        this.stage = stage
        this.fovusStatus = fovusStatus
    }
}
