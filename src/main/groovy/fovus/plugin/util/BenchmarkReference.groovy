package fovus.plugin.util

import groovy.transform.CompileStatic

/** A benchmark and the preset to use with it. Fovus writes the two together as {@code <benchmark>:<preset>}. */
@CompileStatic
class BenchmarkReference {
    private static final String SEPARATOR = ':'

    final String benchmark
    final String preset

    private BenchmarkReference(String benchmark, String preset) {
        this.benchmark = benchmark
        this.preset = preset
    }

    /**
     * @param benchmark the benchmark setting, which may carry the preset after a colon
     * @param preset the preset setting
     * @param scope the scope of both settings in the Nextflow config, {@code fovus} or {@code ext}
     * @param owner what the settings belong to, added to the error messages
     * @throws IllegalArgumentException for a preset with no benchmark, an empty preset or two presets
     */
    static BenchmarkReference of(Object benchmark, Object preset, String scope, String owner = '') {
        final reference = benchmark?.toString()
        final separatorIndex = reference == null ? -1 : reference.indexOf(SEPARATOR)
        final name = trimToNull(separatorIndex < 0 ? reference : reference.substring(0, separatorIndex))
        final presetOfName = separatorIndex < 0 ? null : trimToNull(reference.substring(separatorIndex + 1))
        final presetOfSetting = trimToNull(preset?.toString())

        if (!name && (presetOfName || presetOfSetting)) {
            throw new IllegalArgumentException("[FOVUS] `${scope}.preset` needs `${scope}.benchmark`${owner}: a preset belongs to one benchmark.")
        }
        if (separatorIndex >= 0 && !presetOfName) {
            throw new IllegalArgumentException("[FOVUS] The benchmark ${reference}${owner} has no preset after the colon.")
        }
        if (presetOfName && presetOfSetting) {
            throw new IllegalArgumentException("[FOVUS] Set the preset in `${scope}.preset` or after the colon of `${scope}.benchmark`, not in both${owner}.")
        }
        return new BenchmarkReference(name, presetOfName ?: presetOfSetting)
    }

    /**
     * The reference in the form Fovus records on a job, with a scope marker on both sides. Fovus rebuilds the
     * benchmark side from the benchmark of the job, so its marker only has to be valid.
     *
     * @param scopedPreset the preset with its scope marker, such as {@code @personal/fast}
     */
    String qualifiedWith(String scopedPreset) {
        return "${benchmark.startsWith('@') ? '' : '@workspace/'}${benchmark}${SEPARATOR}${scopedPreset}"
    }

    @Override
    String toString() {
        return preset ? "${benchmark}${SEPARATOR}${preset}" : benchmark
    }

    private static String trimToNull(String text) {
        return text?.trim() ?: null
    }
}
