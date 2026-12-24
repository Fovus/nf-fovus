package fovus.plugin.pipeline

class FovusPipeline {
    private String name
    private String pipelineId
    private FovusPipelineStatus status
    private String benchmarkName
    private String benchmarkReference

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

    String getBenchmarkName() {
        return benchmarkName
    }

    String getBenchmarkReference() {
        return benchmarkReference
    }

    String describeBenchmark() {
        return benchmarkReference ?: benchmarkName ?: 'none'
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
