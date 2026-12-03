package fovus.plugin

/** A status Fovus reports for a task or for its job */
interface FovusStatus {

    /** The lookup failed: the Fovus CLI could not be run or gave no usable answer */
    boolean isUnknown()

    /** Nextflow shows the task as running (a Created status counts); true once it has ended too */
    boolean hasStarted()

    /** The work has ended on Fovus, so its exit file can be trusted */
    boolean hasEnded()
}
