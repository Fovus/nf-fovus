# nf-fovus plugin

## Configuration

```groovy
plugins { id 'nf-fovus' }

fovus {
    cliPath      = '/opt/miniconda3/bin/fovus'  // optional, defaults to 'fovus'
    pipelineName = 'my-pipeline'                // required for local runs, optional on Fovus-hosted ones
    projectName  = 'my-project'                 // optional
    shareWithAdministrators = true              // optional, defaults to false
    benchmark    = 'acme/rnaseq'  // the pipeline benchmark, needed unless every process names its own
    preset       = 'fast'  // optional, a preset of that benchmark
}
```

`shareWithAdministrators = true` shares a pipeline newly created by this run with workspace
administrators (workspace Owners and cost-center Admins), who get read access to the pipeline, its
jobs and files. It only applies when the run creates a new pipeline: it is ignored when the run
reuses an existing one (resume via the local cache, or a Fovus-hosted run). Requires Fovus CLI
2.0.71 or later.

Every process needs a benchmark: set `fovus.benchmark` for the whole pipeline, or `ext.benchmark` on
each process. When a process has neither, the run stops before its first job and names the processes.
`Default` counts as no benchmark. A pipeline that already has a benchmark on Fovus, such as a
Fovus-hosted one, needs neither.

`benchmark` is a pipeline benchmark reference: a name, an alias, or `default/nextflow`. The plugin
sends it when it creates the pipeline, not on Fovus-hosted runs. The plugin needs the `fovus` CLI
2.0.78 or later, and it stops the run with the upgrade command `pip install --upgrade fovus` on an
older one.

You can use the same config file for a pipeline that Fovus hosts; you don't need to remove `benchmark`.
A Fovus-hosted run uses the benchmark and preset set when the pipeline was created, or `default/nextflow`
when none was. When `fovus.benchmark` or `fovus.preset` names another one, the run goes on and the plugin
logs one warning with both names. An old name of a renamed benchmark counts as the same benchmark.
`ext.benchmark` on a process is still used.

A rerun that reuses a pipeline already on Fovus, with a `benchmark` that differs from the pipeline's
current benchmark, updates the pipeline's benchmark before its first job starts. Removing `benchmark`
from the config puts a reused pipeline back on `default/nextflow`. The rerun keeps its work folder and
its `-resume` cache: tasks already cached keep their old results, and only the tasks that run again use
the new benchmark. If the update fails, the
run stops before any job is sent. To go on, either set `fovus.pipelineName` to a new name, which
creates a new pipeline, or set `fovus.benchmark` to the old benchmark, or remove `fovus.benchmark` if
the pipeline had none. Two runs that use the same pipeline name at the same time share that pipeline,
so one of them can switch the benchmark the other is using.

Fovus picks each process's benchmark in this order: the process's `ext.benchmark`, then the process
map entry for the process's name, then the baseline. `ext.benchmark` used to be called
`ext.benchmarkingProfileName`, which still works; when both are set, `ext.benchmark` wins.

### Presets

A preset is a named set of settings of one benchmark. Give it in its own option, or after a colon:

```groovy
fovus {
    benchmark = 'acme/rnaseq'
    preset    = 'fast'                   // the same as benchmark = 'acme/rnaseq:fast'
}

process {
    withName: 'STAR_ALIGN' {
        ext.benchmark = 'acme/star'
        ext.preset    = '@personal/fast' // the same as ext.benchmark = 'acme/star:@personal/fast'
        ext.maxvCpu   = 16               // ext values win over the preset
    }
}
```

Without a scope marker (`@fovus/`, `@workspace/` or `@personal/`), Fovus finds the preset by its name.
A preset needs a benchmark next to it, and the run stops when it has none, when two presets are given
or when a process names a preset that does not exist.

- **`ext.preset`** sets the job settings of the process, such as its vCPUs, memory, walltime, container
  and storage connectors. Any other `ext` value wins over the preset. With `ext.jobConfigFile`, the file
  also wins over the preset; the preset of a pipeline's own process benchmark, such as
  `acme/rnaseq/star`, does not work together with a job config file.
- **`fovus.preset`** is sent when the plugin creates the pipeline, not on Fovus-hosted runs. For a local
  run, Fovus records the preset on the pipeline but does not apply the process settings in it. To use
  them, download the preset with `fovus benchmark preset download` and pass its config file to
  `nextflow run` with `-c`, or set `ext.preset` on the processes.
- Fovus cannot change the preset of an existing pipeline. A rerun that asks for another one logs a
  warning and goes on with the preset the pipeline has. To use the new preset, set `fovus.pipelineName`
  to a new name.

When the default config of a benchmark has no time-to-cost priority ratio, the plugin uses `0.5/0.5`,
the default of Fovus.

A top-level `process { ext.benchmark = ... }` applies to every process. It bypasses the pipeline
benchmark for all of them, so neither the process map nor the baseline is used. The plugin logs a
warning when `fovus.benchmark` is set and every process names the same benchmark, unless that benchmark is Default, Default CPU or Default GPU.

## Automated authentication (`fovus.auth`)

By default the plugin assumes `fovus` is already authenticated on the host, ie a human has already
run `fovus auth login`. That works for interactive local runs, but an internal tool that triggers
Nextflow pipelines automatically (a headless/CI/service context) has no interactive session and no
way to establish one.

Set `fovus.auth` to let such a run authenticate without any interactive login step:

```groovy
fovus {
    pipelineName = 'my-pipeline'

    auth {
        email               = secrets.FOVUS_EMAIL
        personalAccessToken = secrets.FOVUS_PAT
    }
}
```

Store the values first with Nextflow's local secrets store:

```bash
nextflow secrets set FOVUS_EMAIL 'automation@corp.com'
nextflow secrets set FOVUS_PAT   'your-personal-access-token'
```

Notes:

- **Both fields are required together**, and **both must be set via `secrets.X`** — a literal string
  or a `System.getenv(...)`-sourced value fails at startup with a clear error. This is enforced
  structurally (not by inspecting the resolved value), so there is exactly one supported pattern.
- Neither set → the feature is inactive and the plugin behaves exactly as it does today: any existing
  interactive session, or an ambient `FOVUS_EMAIL`/`FOVUS_PAT` already exported by the launching
  process, continues to work unchanged.
- The plugin never calls `fovus auth login` and never touches `~/.fovus/.credentials` — it only
  injects `FOVUS_EMAIL`/`FOVUS_PAT` into the environment of every `fovus` CLI subprocess it spawns,
  and relies on the Fovus CLI's own environment-variable login to authenticate, cache, and refresh the
  session. This keeps an automated run fully isolated from any interactive session on the same host,
  and never puts the token on a process's command-line arguments.
- This only applies when Nextflow is running in `LOCAL` workflow-host mode; it has no effect on a
  pipeline already running inside Fovus's own managed `REMOTE` execution context.
- On a **shared host**, run each automated pipeline under its own OS user or container — environment
  variables are readable by other processes running as the same OS user via `/proc/<pid>/environ`.
- **Requires a Fovus CLI release that supports `FOVUS_EMAIL`/`FOVUS_PAT` environment-variable login.**
  There is no fallback for older CLI versions. The minimum CLI version will be documented here once
  that release is tagged.

## Storage connectors

A storage connector grants a Fovus job IAM access to an S3 bucket. Declare the connectors a process
needs with the `storageConnectors` process directive:

```groovy
process alignReads {
    ext.storageConnectors = ['reference-genomes', 'team-shared-2024']

    script:
    """
    aws s3 cp s3://my-reference-bucket/hg38.fa .
    """
}
```

The attribute is **optional**. A pipeline that never mentions `storageConnectors` behaves exactly as
before: the job is created with an empty list and nothing else changes.

Set it for every process at once in `nextflow.config`:

```groovy
process {
    ext.storageConnectors = ['reference-genomes']
}
```

...or per process, which overrides the pipeline-wide value:

```groovy
process {
    withName: 'publishResults' {
        ext.storageConnectors = ['reference-genomes', 'results-archive']
    }

    ext.storageConnectors = ['reference-genomes']
}
```

Put the pipeline-wide `ext` line after the `withName` block. Nextflow's default (v1) config parser
drops the selector when a plain `ext` line comes before it.

It can also come from a JSON job config file (`ext.jobConfigFile`) or a benchmarking profile:

```json
{
  "storageConnectors": ["reference-genomes"]
}
```

`ext.storageConnectors` on the process wins over either of those, matching the precedence used by
every other Fovus job attribute.

### Pre-configured resources

Once, before the first job starts, the plugin sends resource configurations to
`fovus pipeline pre-config-resources`, so Fovus can provision the pipeline's resources ahead of the
first job. There is one configuration for each process that the workflow uses and that runs on the
`fovus` executor. Processes that are never called, or that run on another
executor, are not sent. `storageConnectors` travels with those configurations, which is what lets
an on-demand pcluster be created with the IAM roles its jobs will need. Nothing is sent for a
`-preview` run, because it submits no jobs.

Each `ext` is read the way the process's first attempt sees it, so `withName` and `withLabel` rules
apply, and closures that read `params` or `task.attempt` (which is 1) are resolved. A value that
needs task inputs, such as `meta`, cannot be resolved up front. It is left out with a warning and
is still applied when the job is submitted.

Every Fovus process is sent with its process name, with or without a benchmark. Per-process
connectors override the pipeline-wide ones in the payload, and a process that declares none inherits the
pipeline-wide list; setting `ext.storageConnectors = []` on a process clears the pipeline-wide list
for it, in the payload as well as on the job.

When a process names a preset, the preset's settings are sent too, such as its time-to-cost ratio, vCPUs,
memory and storage, so Fovus prepares the instance type the job will ask for. `ext` values win over the
preset, and the `disk` directive wins over its storage. A value left out above falls back to the preset's.

The payload follows the same precedence as the job, so connectors named in a process's
`ext.jobConfigFile` are read from that file and sent too. Connectors that come from a benchmarking
profile are not read locally - the profile name travels with the configuration, so Fovus resolves
them server side.

### What a connector grants, per execution path

`storageConnectors` means three different things depending on how the work is executed. **Nextflow
work is pipeline-shaped, so the union behaviour is the one that applies to nf-fovus runs.**

| Execution path | Behaviour |
| --- | --- |
| **Pipeline job** (every nf-fovus process) | **Union** - connectors declared on **any** job in a pipeline are reachable from **every** job in that pipeline |
| Standalone batch job | **Enforcing** - the job gets access to exactly the connectors it lists |
| Standalone pcluster / Slurm job | **Enforcing** - the job gets access to exactly the connectors it lists |

Because an nf-fovus run is a pipeline, declaring a connector on one process makes it reachable from
all of them. Restricting a bucket to a single process is not something `storageConnectors` can
express - do not rely on it for isolation between processes of the same pipeline.

Storage connectors grant **IAM access only**; they do not mount anything into the task work
directory. Reach the bucket with the AWS CLI or an SDK from inside your process script.

### Validation

The plugin checks the **name shape only**, before the job is submitted. A connector name may contain
letters, digits and hyphens (`^[a-zA-Z0-9-]+$`) - no spaces, underscores or slashes. A malformed
entry fails the run immediately and names the offending value:

```
[Fovus] Invalid storage connector name: 'team_shared'. A storage connector name may only contain
letters, digits and hyphens (^[a-zA-Z0-9-]+$).
```

Whether a connector actually exists, and whether you are entitled to use it, is decided **server
side** at submission time and is deliberately not checked or cached locally - entitlement can change
between a local check and the submission. The server's rejection is surfaced verbatim, and it
distinguishes an unknown connector from one you are not entitled to.


## Direct mode: run without mounting Fovus storage

By default the plugin mounts Fovus storage on the machine running Nextflow (`fovus storage mount`),
which needs FUSE. If you cannot mount FUSE there, point `workDir` at Fovus storage instead:

```groovy
workDir = 'fovus:///fovus-storage/pipelines'

fovus {
    pipelineName = 'my-pipeline'
}
```

or on the command line: `nextflow run main.nf -w fovus:///fovus-storage/pipelines`.

In direct mode the plugin reads and writes the pipeline's work directory with the AWS S3 SDK, using
short-lived credentials it gets from the Fovus CLI. Nothing is mounted, and compute nodes see the same
files at `/fovus-storage/pipelines/...` as in mount mode.

- It needs a Fovus CLI that provides storage credentials. If yours is too old, the run stops and asks
  you to run `pip install --upgrade fovus`.
- It is only for pipelines launched on your own machine; Fovus-hosted runs always use the mount.
- `workDir` must be exactly `fovus:///fovus-storage/pipelines`.
- Local and remote (`http`, `s3://`) inputs are uploaded into the pipeline's work directory. Inputs
  already in Fovus storage are read in place, not copied: `fovus:///fovus-storage/files/...` (your files)
  and `fovus:///fovus-storage/jobs/<jobId>/...` (the outputs of your jobs). Globs work on them.
- Fovus Library inputs, `fovus:///fovus-storage/library/...`, are read on the compute node, never on your
  machine: see [Fovus Library inputs](#fovus-library-inputs).
- `publishDir` can target a local folder or Fovus storage `files/`, for example
  `publishDir 'fovus:///fovus-storage/files/results'`. `jobs/` is read-only: publishing there fails with
  "Fovus storage jobs/ is read-only".
  - A local folder gets a download of the results.
  - As for any remote work directory, the `symlink`, `link` and `rellink` modes, and an unset mode,
    become `copy`.
  - `overwrite` (the default) replaces an existing object in `files/` with the new one. The credentials
    cannot delete the old one first: the plugin warns that it stays in Fovus storage until the new one
    replaces it.
  - `mode: 'move'` copies and leaves the source files in the pipeline's work directory in Fovus storage,
    with a warning, because the direct-mode credentials cannot delete.
  - Each of these warnings is logged once per storage area (`files/`, `pipelines/`), and further ones at
    debug level.
- `fovus://` paths work only in direct mode, except Fovus Library paths, which work in both modes. In a
  run with a mount the others fail with this message, and you use the mounted path instead:

  ```
  Fovus storage paths (fovus://) can only be used in direct mode (workDir = 'fovus:///fovus-storage/pipelines'), after the Fovus executor has started. With a Fovus storage mount, use the mounted path instead.
  ```
- Files over 16 MiB are uploaded in parts, at most four at a time per file, and a failed request is retried.
  A download is one request, retried as a whole, into a temporary file that is moved into place once it is
  complete. Data the plugin streams rather than uploads from a local file is limited in size: about
  156 GiB when its size is not known in advance, and about 312 GiB when it is, as for a remote input
  that reports its size or a publish into `files/` (larger ones fail before anything is uploaded).
  Uploading a local file has no such limit.
- When an upload in parts fails or is cancelled, the AWS SDK may log a WARN "Failed to abort previous
  multipart upload": the direct-mode credentials cannot abort uploads. It is harmless: the parts already
  sent never become a file, and stay invisible until the bucket's lifecycle rule removes them.
- `cleanup = true` has no effect, as for any remote work directory in Nextflow.
- Switching a pipeline between mount and direct mode re-runs its tasks on `-resume`.
- The short-lived credentials can reach your whole Fovus storage bucket. The plugin keeps itself to the
  pipeline's own folder, Nextflow's scratch folders (`pipelines/tmp/`, `pipelines/collect-file/`), `files/`
  and, for reading only, `jobs/`.
- Do not turn on debug or trace logging for `io.netty` or `software.amazon` (for example `-trace io.netty`
  or `-debug software.amazon`) in direct mode. Their output includes the signed request headers and the
  session token (Netty's dumps of each request, and the SDK's request signer logging each request it
  signs), which would end up in `.nextflow.log`. Nextflow's default log levels do not enable it.
- Your own AWS credentials are neither used nor changed: `s3://` inputs from your buckets keep using them.
  Your AWS configuration, such as a custom endpoint URL, does not apply to Fovus storage either.

## Fovus Library inputs

The Fovus Library, `/fovus-storage/library/`, is mounted on every Fovus compute node and on the Fovus
pipeline host. It is not mounted on your own machine, in mount mode or direct mode, and the plugin never
reads a Library file there: tasks read it at `/fovus-storage/library/...` on the compute node, without a
copy.

Write Library inputs as `fovus://` paths, in either mode:

```groovy
reference = file('fovus:///fovus-storage/library/genomes/hg38/hg38.fa', checkIfExists: true)
```

- The plugin checks that a Library path exists, and gets its size and date, with `fovus storage list`, so
  `checkIfExists`, globs and `-resume` work. This needs a Fovus CLI that lists the Library; upgrade it with
  `pip install --upgrade fovus`.
- A workflow step that reads a Library file's content on your machine, such as `.text`, `splitCsv`, or a
  copy to a local folder, fails with this message:

  ```
  Fovus Library files can only be read inside Fovus. Tasks read them at /fovus-storage/library/.
  ```

  Read the file in a task instead. Workflow code cannot copy a Library file into `files/` either (this
  fails with the same message): copy it in a task, or with `fovus storage copy`.
- The Library is read-only: writing to it fails with "The Fovus Library is read-only."
- In mount mode, a plain path such as `/fovus-storage/library/genomes/hg38/hg38.fa`, or the same path under
  your mount folder, still reaches tasks as `/fovus-storage/library/...`. But Nextflow checks plain paths
  on your machine, where the Library does not exist, and the plugin cannot change that: `checkIfExists`
  fails with `No such file or directory: /fovus-storage/library/...`, a glob matches nothing, and
  `-resume` cannot tell when the file changes. Use the `fovus://` form.
- Pipelines that run on the Fovus pipeline host are not affected: the Library is mounted there, and both
  forms work as before.

## Building

To build the plugin:
```bash
make assemble
```

## Tests

`./gradlew test` runs the unit tests. `./gradlew integrationTest` runs the direct-mode S3 tests against a
MinIO container, so it needs Docker. Set `FOVUS_MINIO_IMAGE` to a MinIO image to use; the default tag is
no longer published on Docker Hub.

## Testing with Nextflow

The plugin can be tested without a local Nextflow installation:

1. Build and install the plugin to your local Nextflow installation: `make install`
2. Run a pipeline with the plugin: `nextflow run hello -plugins nf-fovus@0.1.0`

## Publishing

Plugins can be published to a central plugin registry to make them accessible to the Nextflow community. 


Follow these steps to publish the plugin to the Nextflow Plugin Registry:

1. Create a file named `$HOME/.gradle/gradle.properties`, where $HOME is your home directory. Add the following properties:

    * `npr.apiKey`: Your Nextflow Plugin Registry access token.

2. Use the following command to package and create a release for your plugin on GitHub: `make release`.


> [!NOTE]
> The Nextflow Plugin registry is currently available as preview technology. Contact info@nextflow.io to learn how to get access to it.
> 
