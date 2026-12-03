package fovus.plugin

/** A status Fovus reports for a task or for its job */
interface FovusStatus {

    /** The lookup failed: the Fovus CLI could not be run or gave no usable answer */
    boolean isUnknown()

    /** Fovus has taken on the work, so Nextflow shows the task as running; true once it has ended too */
    boolean hasStarted()

    /** The work has ended on Fovus, so its exit file can be trusted */
    boolean hasEnded()
}
