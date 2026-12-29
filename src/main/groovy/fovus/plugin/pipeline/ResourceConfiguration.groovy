package fovus.plugin.pipeline

import fovus.plugin.job.FovusJobConfig
import fovus.plugin.job.JobConstraints
import fovus.plugin.job.Objective
import fovus.plugin.job.TaskConstraints
import groovy.transform.Canonical
import groovy.transform.EqualsAndHashCode
import groovy.transform.MapConstructor

import java.util.regex.Pattern

@Canonical
@MapConstructor
@EqualsAndHashCode
class ResourceConfiguration {
    String processName
    String benchmarkingProfileName
    String timeToCostPriorityRatio
    Number minvCpu
    Number maxvCpu
    Number minvCpuMemGiB
    Number minGpu
    Number maxGpu
    Number minGpuMemGiB
    String computingDevice
    Boolean enableHyperthreading
    Boolean allowPreemptible
    String[] supportedCpuArchitectures
    Boolean isResumableWorkload
    Boolean isHybridStrategyAllowed
    Boolean isMultiRegionScalingAllowed
    List<String> allowedRegionList
    Number walltimeHours
    Number storageGiB
    Boolean isMemoryAutoRetryEnabled
    List<String> storageConnectors

    // How Groovy renders a closure's class and hash code, for instance Foo$_run_closure6$_closure22@6fde6f05.
    private static final Pattern CLOSURE_RENDERING = Pattern.compile('\\$_(run_)?closure\\d+(\\$_closure\\d+)*@[0-9a-f]+')

    /**
     * Tells whether a config value holds real data. Nextflow hands over a closure, or a ConfigObject for
     * an unknown name, when it could not evaluate an entry; those must never be sent to Fovus. A closure
     * that was coerced into a String leaves its rendering behind, which is what the text check looks for.
     */
    static boolean isResolvedValue(Object value) {
        if (value instanceof Closure || value instanceof ConfigObject) {
            return false
        }
        if (value instanceof CharSequence) {
            final text = value.toString()
            return !CLOSURE_RENDERING.matcher(text).find()
        }
        if (value instanceof Map) {
            return value.values().every { isResolvedValue(it) }
        }
        if (value instanceof Collection || value instanceof Object[]) {
            return value.every { isResolvedValue(it) }
        }
        return true
    }

    /**
     * Takes every value that is still unset from the job config a job starts from. A setting which that config
     * leaves out gets the default a job sends for it, so Fovus prepares the instance type the job will ask for.
     */
    void fillUnsetFrom(FovusJobConfig jobConfig) {
        final jobConstraints = jobConfig.constraints?.jobConstraints ?: new JobConstraints()
        final taskConstraints = jobConfig.constraints?.taskConstraints ?: new TaskConstraints()
        final objective = jobConfig.objective ?: new Objective()

        final Map<String, Object> values = [
                storageConnectors        : jobConfig.storageConnectors ?: null,
                timeToCostPriorityRatio  : objective.timeToCostPriorityRatio,
                supportedCpuArchitectures: jobConstraints.supportedCpuArchitectures as String[],
                allowedRegionList        : jobConstraints.allowedRegionList ?: null
        ]
        ['computingDevice', 'enableHyperthreading', 'allowPreemptible', 'isResumableWorkload', 'isHybridStrategyAllowed',
         'isMultiRegionScalingAllowed', 'isMemoryAutoRetryEnabled'].each { values[it] = jobConstraints[it] }
        ['minvCpu', 'maxvCpu', 'minvCpuMemGiB', 'minGpu', 'maxGpu', 'minGpuMemGiB', 'storageGiB',
         'walltimeHours'].each { values[it] = taskConstraints[it] }

        values.each { name, value ->
            if (this[name] == null) {
                this[name] = value
            }
        }
    }

    boolean hasOnlyResolvedValues() {
        return properties.every { name, value -> name == 'class' || isResolvedValue(value) }
    }
}
