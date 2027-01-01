package fovus.plugin.pipeline

class FovusPipeline {
    private String name
    private String pipelineId
    private FovusPipelineStatus status
    private String benchmarkName
    private String benchmarkReference
    private String benchmarkId

    FovusPipeline(String name, String pipelineId) {
        this.name = name
        this.pipelineId = pipelineId
    }

    FovusPipeline(String name, String pipelineId, FovusPipelineStatus status) {
        this(name, pipelineId)
        this.setStatus(status)
    }

    FovusPipeline(String name, String pipelineId, FovusPipelineStatus status, String benchmarkName,
                  String benchmarkReference) {
        this(name, pipelineId, status)
        this.benchmarkName = benchmarkName
        this.benchmarkReference = benchmarkReference
    }

    FovusPipeline(String name, String pipelineId, FovusPipelineStatus status, String benchmarkName,
                  String benchmarkReference, String benchmarkId) {
        this(name, pipelineId, status, benchmarkName, benchmarkReference)
        this.benchmarkId = benchmarkId
    }

    /** Stays the same when the benchmark is renamed; null when Fovus reports none. */
    String getBenchmarkId() {
        return benchmarkId
    }

    String getBenchmarkName() {
        return benchmarkName
    }

    String getBenchmarkReference() {
        return benchmarkReference
    }

    /** The preset the pipeline was created with, such as {@code @workspace/default}; null when Fovus reports none. */
    String getPreset() {
        final parts = benchmarkReference?.split(':', 2)
        return parts?.length == 2 ? parts[1].trim() ?: null : null
    }

    String describeBenchmark() {
        return withoutPreset(benchmarkReference) ?: benchmarkName ?: 'none'
    }

    /**
     * The benchmark part of a reference, such as {@code @workspace/rnaseq} of
     * {@code @workspace/rnaseq:@workspace/default}; null for a blank reference.
     */
    static String withoutPreset(String reference) {
        final benchmark = reference?.split(':', 2)?.first()?.trim()
        return benchmark ?: null
    }

    String getName() {
        return name
    }

    String getPipelineId() {
        return pipelineId
    }

    FovusPipelineStatus getStatus() {
        return status
    }

    void setStatus(FovusPipelineStatus status) {
        this.status = status
    }
}
