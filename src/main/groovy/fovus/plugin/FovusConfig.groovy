package fovus.plugin

import fovus.plugin.util.BenchmarkReference
import fovus.plugin.util.FovusEnvironment
import groovy.transform.CompileStatic
import jdk.jfr.Description
import nextflow.Session
import nextflow.config.spec.ConfigOption
import nextflow.config.spec.ConfigScope
import nextflow.config.spec.ScopeName


/**
 *
 * Global configurations needed to run Fovus commands.
 *
 * User can specify the configurations in the nextflow.config file.
 * For example:
 *
 * fovus {
 *     cliPath = '/opt/miniconda3/bin/fovus'
 *     benchmark = 'acme/rnaseq'
 * }
 */
@ScopeName('fovus')
@Description('Configurations for running Nextflow pipelines on Fovus.')
@CompileStatic
class FovusConfig implements ConfigScope {
    @ConfigOption
    @Description("""
        Path to the local installation of the Fovus CLI.
        This option is useful when the Fovus CLI is not in the system PATH (e.g., the Fovus CLI is installed in a conda environment). 
        
        Defaults to `fovus`.
    """)
    final public String cliPath

    @ConfigOption
    @Description("""
        A name (e.g., `my-pipeline`) representing this Nextflow workflow on Fovus.
        Required for local runs. Optional on Fovus-hosted runs, where the pipeline already exists.
        
        If an existing pipeline name is found in the local cache, the same pipeline will be used.
        Otherwise, a new pipeline will be created.
        
        The pipeline and its jobs can be found at `https://app.fovus.co/pipelines`. 
    """)
    final public String pipelineName

    @ConfigOption
    @Description('(Optional) The project name to group jobs and pipelines for budget management.')
    final public String projectName

    @ConfigOption
    @Description("""
        (Optional) When `true`, a pipeline newly created by this run is shared with workspace administrators,
        who get READ access to the pipeline, its jobs and files.

        Ignored when the run reuses an existing pipeline (resume via the local cache, or Fovus-hosted runs).
        Requires Fovus CLI 2.0.71 or later. Defaults to `false`.
    """)
    final public boolean shareWithAdministrators

    @ConfigOption
    @Description("""
        (Optional) The pipeline benchmark reference (a name, an alias or `default/nextflow`) sent when the plugin
        creates the pipeline, and applied by updating the pipeline when a rerun reuses it with a different benchmark.
        Without it, each process needs its own `ext.benchmark`.

        A Fovus-hosted run uses the benchmark set when the pipeline was created instead, and logs a warning when
        this names another one.
    """)
    final public String benchmark

    @ConfigOption
    @Description("""
        (Optional) The preset of `fovus.benchmark` to create the pipeline with, optionally with a scope marker, such
        as `@personal/fast`. Default: your own default preset of the benchmark, else `default`. The preset of an
        existing pipeline cannot be changed. A Fovus-hosted run uses the preset set when the pipeline was created
        instead, and logs a warning when this names another one.
    """)
    final public String preset

    @Description('(Optional) Non-interactive Fovus CLI authentication for automated runs. See `fovus.auth`.')
    final public FovusAuthConfig auth

    /** Required by extension point - DO NOT REMOVE */
    FovusConfig() {
        this.auth = new FovusAuthConfig()
    }

    FovusConfig(Map config) {
        this(config, new FovusAuthConfig())
    }

    FovusConfig(Map config, FovusAuthConfig auth) {
        this.cliPath = config.cliPath ?: "fovus"
        this.pipelineName = resolvePipelineName(config.pipelineName as String, FovusEnvironment.isHostedMode(),
                                                FovusEnvironment.getPipelineId())
        this.projectName = config.projectName ?: null
        final reference = BenchmarkReference.of(config.benchmark, config.preset, 'fovus')
        this.benchmark = reference.benchmark
        this.preset = reference.preset

        final shareWithAdministrators = config.shareWithAdministrators
        if (shareWithAdministrators != null && !(shareWithAdministrators instanceof Boolean)) {
            throw new IllegalArgumentException(
                    "[FOVUS] fovus.shareWithAdministrators must be true or false, got: ${shareWithAdministrators}")
        }
        this.shareWithAdministrators = shareWithAdministrators as Boolean ?: false
        this.auth = auth ?: new FovusAuthConfig()
    }

    /** A hosted run's pipeline already exists, so its ID stands in for a name the config leaves out. */
    static String resolvePipelineName(String configuredName, boolean isHostedMode, String hostedPipelineId) {
        final pipelineName = configuredName ?: (isHostedMode ? hostedPipelineId : null)

        if (!pipelineName) {
            throw new IllegalArgumentException("[FOVUS] Pipeline name is required.")
        }

        return pipelineName
    }

    String getCliPath() {cliPath}

    String getPipelineName() { pipelineName }

    boolean getShareWithAdministrators() { shareWithAdministrators }

    String getBenchmark() { benchmark }

    String getPreset() { preset }

    FovusAuthConfig getAuth() { auth }

    /**
     * @return The environment every `fovus` CLI subprocess spawned with this config should carry,
     *  ie {@code FOVUS_EMAIL}/{@code FOVUS_PAT} when {@link #auth} is configured, unchanged otherwise.
     */
    Map<String, String> cliEnv() {
        return FovusAuthConfig.buildEnvironment(auth, [:])
    }

    /**
     * Scrub the configured personal access token out of {@code text}, eg before logging CLI output
     * or embedding it in an exception message. A no-op when {@link #auth} is not configured.
     */
    String redactSecret(String text) {
        return FovusUtil.redact(text, auth?.personalAccessToken)
    }

    /**
     * Build the `fovus` config for a run, resolving `fovus.auth` with the `LOCAL`-vs-`REMOTE`
     * workflow-host scoping applied (see {@link FovusAuthConfig#resolve}).
     */
    static FovusConfig fromSession(Session session) {
        final fovusConfigMap = session.config.navigate('fovus') as Map ?: [:]
        final authConfig = FovusAuthConfig.resolve(fovusConfigMap.get('auth') as Map, session?.getConfigFiles(),
                                                    FovusEnvironment.isHostedMode(), session?.profile)
        return new FovusConfig(fovusConfigMap, authConfig)
    }
}
