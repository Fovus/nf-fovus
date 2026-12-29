package fovus.plugin.job

import groovy.json.JsonGenerator
import groovy.json.JsonSlurper
import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class FovusJobConfigTest extends Specification {

    @TempDir
    Path workDir

    /** The same generator {@link FovusJobConfig#toJson} uses to write the create-job payload. */
    private static Map payload(FovusJobConfig config) {
        final json = new JsonGenerator.Options().excludeNulls().build().toJson(config)
        return new JsonSlurper().parseText(json) as Map
    }

    def 'storageConnectors should default to an empty list on a bare job config'() {
        expect:
        new FovusJobConfig().storageConnectors == []
    }

    def 'resolveStorageConnectors should default to an empty list when the attribute is absent or null'() {
        expect:
        FovusJobConfig.resolveStorageConnectors(extensionValue, defaultConnectors) == []

        where: 'the attribute is absent on the process, on the job config, or explicitly null on either'
        extensionValue | defaultConnectors
        null           | null
        null           | []
        []             | null
        []             | ['ignored-because-overridden'] as List<String>
        null           | [] as List<String>
    }

    def 'resolveStorageConnectors should keep a populated list'() {
        expect:
        FovusJobConfig.resolveStorageConnectors(['team-shared', 'archive-2024', 'ABC'], null) ==
                ['team-shared', 'archive-2024', 'ABC']
    }

    def 'resolveStorageConnectors should fall back to the job config value when the process does not set one'() {
        expect:
        FovusJobConfig.resolveStorageConnectors(null, ['from-job-config'] as List<String>) == ['from-job-config']
    }

    def 'resolveStorageConnectors should let the process override the job config value'() {
        expect:
        FovusJobConfig.resolveStorageConnectors(['from-process'], ['from-job-config'] as List<String>) ==
                ['from-process']
    }

    def 'resolveStorageConnectors should drop duplicates'() {
        expect:
        FovusJobConfig.resolveStorageConnectors(['shared', 'shared', 'other'], null) == ['shared', 'other']
    }

    def 'resolveStorageConnectors should ignore a process value that is not a list'() {
        expect:
        FovusJobConfig.resolveStorageConnectors('not-a-list', ['from-job-config'] as List<String>) ==
                ['from-job-config']
    }

    def 'resolveStorageConnectors should reject a malformed connector name and name the offending entry'() {
        when:
        FovusJobConfig.resolveStorageConnectors(['fine-one', offending], null)

        then:
        def error = thrown(Error)
        error.message.contains('Invalid storage connector name')
        error.message.contains("'${offending}'")

        where: 'anything outside letters, digits and hyphens is refused'
        offending << ['has space', 'has_underscore', 'has/slash', 'has.dot', 'UPPER lower', '', 'ünïcode']
    }

    def 'the malformed-name error should spell out the allowed shape'() {
        when:
        FovusJobConfig.resolveStorageConnectors(['team_shared'], null)

        then:
        def error = thrown(Error)
        error.message == "[Fovus] Invalid storage connector name: 'team_shared'. " +
                'A storage connector name may only contain letters, digits and hyphens (^[a-zA-Z0-9-]+$).'
    }

    def 'resolveStorageConnectors should reject a non-string entry'() {
        when:
        FovusJobConfig.resolveStorageConnectors(['fine-one', 42], null)

        then:
        def error = thrown(Error)
        error.message.contains('Invalid storage connector name')
    }

    def 'a job config JSON without storageConnectors should parse to an empty list'() {
        expect:
        FovusJobConfigBuilder.fromJsonString('{"objective": {"timeToCostPriorityRatio": "0.5/0.5"}}')
                .storageConnectors == []
    }

    def 'a job config JSON with a null storageConnectors should parse to an empty list'() {
        expect:
        FovusJobConfigBuilder.fromJsonString('{"storageConnectors": null}').storageConnectors == []
    }

    def 'a job config JSON entry that is not a string should be rejected rather than coerced'() {
        when: 'Jackson would otherwise bind the scalar into a List<String> as its string form'
        FovusJobConfigBuilder.fromJsonString("""{"storageConnectors": ["fine-one", ${offending}]}""")

        then:
        def error = thrown(Error)
        error.message.contains('Invalid storage connector name')

        where:
        offending << ['42', 'true', '12.5']
    }

    def 'a job config JSON with storageConnectors should parse them'() {
        expect:
        FovusJobConfigBuilder.fromJsonString('{"storageConnectors": ["team-shared", "archive-2024"]}')
                .storageConnectors == ['team-shared', 'archive-2024']
    }

    def 'the create-job payload should carry an empty storageConnectors list by default'() {
        expect:
        payload(new FovusJobConfig()).storageConnectors == []
    }

    def 'the create-job payload should carry the configured storageConnectors'() {
        given:
        def config = new FovusJobConfig()

        when:
        config.setStorageConnectors(['team-shared'])

        then:
        payload(config).storageConnectors == ['team-shared']
    }

    def 'setStorageConnectors should turn an explicit null into an empty list'() {
        given:
        def config = new FovusJobConfig()

        when:
        config.setStorageConnectors(null)

        then:
        config.storageConnectors == []
    }

    def 'resolveAllowedRegionList should let the process list win and keep its order'() {
        expect:
        FovusJobConfig.resolveAllowedRegionList(['us-west-2', 'us-east-1'], ['eu-west-1'] as List<String>) ==
                ['us-west-2', 'us-east-1']
    }

    def 'resolveAllowedRegionList should fall back to the default when the process list is null or empty'() {
        expect:
        FovusJobConfig.resolveAllowedRegionList(extensionValue, defaultList) == defaultList

        where:
        extensionValue | defaultList
        null           | ['eu-west-1'] as List<String>
        []             | ['eu-west-1'] as List<String>
        null           | null
        []             | null
    }

    def 'resolveAllowedRegionList should turn GString entries into strings'() {
        given:
        def region = 'us-east-1'

        when:
        def resolved = FovusJobConfig.resolveAllowedRegionList(["${region}"], null)

        then:
        resolved == ['us-east-1']
        resolved[0] instanceof String
    }

    def 'resolveAllowedRegionList should throw naming the attribute for #description'() {
        when:
        FovusJobConfig.resolveAllowedRegionList(extensionValue, null)

        then:
        def error = thrown(Error)
        error.message.startsWith('[Fovus]')
        error.message.contains('ext.allowedRegionList')

        where:
        description              | extensionValue
        'a string value'         | 'us-east-1'
        'a list holding a number' | ['us-east-1', 5]
    }

    def 'the payload should carry allowedRegionList under jobConstraints'() {
        given:
        def config = new FovusJobConfig()
        config.constraints = new Constraints(jobConstraints: new JobConstraints(allowedRegionList: ['us-east-1', 'us-west-2']))

        expect:
        payload(config).constraints.jobConstraints.allowedRegionList == ['us-east-1', 'us-west-2']
    }

    def 'the payload should leave out allowedRegionList when it is null'() {
        given:
        def config = new FovusJobConfig()
        config.constraints = new Constraints(jobConstraints: new JobConstraints())

        expect:
        !payload(config).constraints.jobConstraints.containsKey('allowedRegionList')
    }

    def 'a job config JSON string should bind allowedRegionList'() {
        when:
        def config = FovusJobConfigBuilder.fromJsonString(
                '{"constraints":{"jobConstraints":{"allowedRegionList":["us-east-1","us-west-2"]}}}')

        then:
        config.constraints.jobConstraints.allowedRegionList == ['us-east-1', 'us-west-2']
    }

    def 'a closure ext.allowedRegionList should resolve into the job constraints of a real task'() {
        given:
        final jobConfigFile = workDir.resolve('job_config.json')
        jobConfigFile.text = '''{
            "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
            "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"], "allowedRegionList": ["eu-west-1"]}, "taskConstraints": {}},
            "objective": {},
            "workload": {}
        }'''
        final regions = ['us-east-1', 'us-west-2']
        final task = new TaskRun(name: 'align (1)', workDir: workDir, processor: Stub(TaskProcessor),
                config: new TaskConfig([ext: [jobConfigFile: jobConfigFile.toString(), allowedRegionList: { regions }]]))

        when:
        final config = new FovusJobConfig(null, task, null, null)

        then:
        payload(config).constraints.jobConstraints.allowedRegionList == regions
    }

    private static final String EXPORTED_DEFAULT_CONFIG = '''{
        "benchmark": "Default CPU",
        "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
        "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"]}, "taskConstraints": {}},
        "objective": {},
        "workload": {}
    }'''

    private TaskRun taskWith(Map taskConfig) {
        return new TaskRun(name: 'align (1)', workDir: workDir, processor: Stub(TaskProcessor), config: new TaskConfig(taskConfig))
    }

    def 'ext.benchmark should pick the default config and become the job benchmark'() {
        given:
        final jobClient = Mock(FovusJobClient)
        final task = taskWith([ext: [benchmark: 'star-align']])

        when:
        final config = new FovusJobConfig(jobClient, task, 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig('star-align', 'p-1', 'RNASEQ:ALIGN') >> EXPORTED_DEFAULT_CONFIG
        payload(config).constraints.jobConstraints.benchmarkingProfileName == 'star-align'
    }

    // What `fovus benchmark preset print` printed on Dev for a process benchmark, with other task values.
    private static final String PRESET_CONFIG = '''{
        "jobName": "e2e/star-job",
        "environment": {"containerized": {"container": "Docker", "registryPassword": "", "registryUsername": "",
                                          "imagePath": "ubuntu:22.04", "version": "22.04"}},
        "constraints": {
            "jobConstraints": {"allowPreemptible": true, "computingDevice": "cpu", "enableHyperthreading": false,
                               "isHybridStrategyAllowed": false, "isResumableWorkload": false,
                               "isSubjectToLicenseAvailability": false, "licenseTimeoutHours": 6,
                               "supportedCpuArchitectures": ["x86-64"]},
            "taskConstraints": {"isSingleThreadedTask": false, "maxGpu": 0, "maxvCpu": 32, "minGpu": 0, "minGpuMemGiB": 0,
                                "minvCpu": 4, "minvCpuMemGiB": 16, "parallelismOptimization": false,
                                "scalableParallelism": false, "storageGiB": 77, "walltimeHours": 5}},
        "objective": {"timeToCostPriorityRatio": "0.9/0.1"},
        "workload": {"outputFileList": ["*"], "outputFileOption": "include", "parallelismConfigFiles": [],
                     "remoteInputsForAllTasks": [], "runCommand": "bash .command.sh"},
        "isPostProcessingIncluded": false, "isSearchOutputKeywordsEnabled": false, "keywordSearchInput": [],
        "storageConnectors": ["genomes"],
        "benchmark": "e2e/star:@personal/fast"
    }'''

    def 'a job should start from the preset given by #description, with the ext values on top'() {
        given:
        final jobClient = Mock(FovusJobClient)

        when:
        final config = payload(new FovusJobConfig(jobClient, taskWith([ext: ext + [maxvCpu: 8]]), 'p-1', 'RNASEQ:ALIGN'))

        then:
        1 * jobClient.getPresetJobConfig('e2e/star', 'fast') >> PRESET_CONFIG
        0 * jobClient.getDefaultJobConfig(*_)
        config.constraints.taskConstraints.maxvCpu == 8
        config.constraints.taskConstraints.storageGiB == 77
        config.constraints.taskConstraints.walltimeHours == 5
        config.objective.timeToCostPriorityRatio == '0.9/0.1'
        config.storageConnectors == ['genomes']

        and: 'the job names the plain benchmark, which the CLI also finds for a process benchmark, and records the preset'
        config.constraints.jobConstraints.benchmarkingProfileName == 'e2e/star'
        config.constraints.jobConstraints.qualifiedReference == '@workspace/e2e/star:@personal/fast'

        where:
        description                                   | ext
        'ext.preset'                                  | [benchmark: 'e2e/star', preset: 'fast']
        'ext.preset with ext.benchmarkingProfileName' | [benchmarkingProfileName: 'e2e/star', preset: 'fast']
        'the name of ext.benchmark'                   | [benchmark: 'e2e/star:fast']
        'a closure'                                   | [benchmark: 'e2e/star', preset: { 'fast' }]
    }

    def 'a job with no preset should record none'() {
        given:
        final jobClient = Mock(FovusJobClient) { getDefaultJobConfig(*_) >> EXPORTED_DEFAULT_CONFIG }

        when:
        final config = payload(new FovusJobConfig(jobClient, taskWith([ext: [benchmark: 'star']]), 'p-1', 'RNASEQ:ALIGN'))

        then:
        !config.constraints.jobConstraints.containsKey('qualifiedReference')
    }

    def 'ext.preset #description should stop with a clear error'() {
        when:
        new FovusJobConfig(Stub(FovusJobClient), taskWith([ext: ext]), 'p-1', 'RNASEQ:ALIGN')

        then:
        final error = thrown(IllegalArgumentException)
        error.message.contains(expectedMessage)
        error.message.contains('RNASEQ:ALIGN')

        where:
        description               | ext                                              || expectedMessage
        'with no benchmark'       | [preset: 'fast']                                 || '`ext.preset` needs `ext.benchmark`'
        'with Default'            | [benchmarkingProfileName: 'Default', preset: 'f'] || '`ext.preset` needs `ext.benchmark`'
        'next to a named preset'  | [benchmark: 'star:cheap', preset: 'fast']        || 'not in both'
    }

    def 'a preset next to a job config file should go to the CLI, which puts the file on top of the preset'() {
        given:
        final jobConfigFile = workDir.resolve('job_config.json')
        jobConfigFile.text = EXPORTED_DEFAULT_CONFIG.replace('Default CPU', fileBenchmark)
        final jobClient = Mock(FovusJobClient)

        when:
        final config = payload(new FovusJobConfig(jobClient, taskWith([ext: ext + [jobConfigFile: jobConfigFile.toString()]]),
                                                  'p-1', 'RNASEQ:ALIGN'))

        then:
        0 * jobClient._
        config.constraints.jobConstraints.benchmarkingProfileName == expectedName

        where:
        fileBenchmark | ext                                 || expectedName
        'star'        | [preset: 'fast']                    || 'star:fast'
        'star'        | [benchmark: 'bwa', preset: 'fast']  || 'bwa:fast'
        'star:cheap'  | [:]                                 || 'star:cheap'
    }

    def 'the explicit benchmark name should come from #description'() {
        given:
        final jobClient = Mock(FovusJobClient)
        final task = taskWith(taskConfig)

        when:
        final config = new FovusJobConfig(jobClient, task, 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig(expectedName, 'p-1', 'RNASEQ:ALIGN') >> EXPORTED_DEFAULT_CONFIG
        payload(config).constraints.jobConstraints.benchmarkingProfileName == expectedName

        where:
        description                                     | taskConfig                                                           | expectedName
        'ext.benchmark over ext.benchmarkingProfileName' | [ext: [benchmark: 'a', benchmarkingProfileName: 'b']]                | 'a'
        'ext.benchmarkingProfileName alone'              | [ext: [benchmarkingProfileName: 'b']]                                | 'b'
        'ext.benchmarkingProfileName when ext.benchmark is blank' | [ext: [benchmark: ' ', benchmarkingProfileName: 'b']]      | 'b'
        'the task config benchmarkingProfileName alone'  | [benchmarkingProfileName: 'c']                                       | 'c'
        'ext.benchmarkingProfileName over the task config' | [ext: [benchmarkingProfileName: 'b'], benchmarkingProfileName: 'c'] | 'b'
    }

    def 'a process with no benchmark should ask for the default config with a null name and send no benchmark'() {
        given:
        final jobClient = Mock(FovusJobClient)
        final task = taskWith([:])

        when:
        final config = new FovusJobConfig(jobClient, task, 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig(null, 'p-1', 'RNASEQ:ALIGN') >> EXPORTED_DEFAULT_CONFIG
        !payload(config).constraints.jobConstraints.containsKey('benchmarkingProfileName')
    }

    def 'a process should stop with a clear error when #description and its pipeline has no benchmark'() {
        given:
        final jobClient = Mock(FovusJobClient)

        when:
        new FovusJobConfig(jobClient, taskWith(taskConfig), 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig(requestedName, 'p-1', 'RNASEQ:ALIGN') >> '{}\n'
        0 * jobClient.getDefaultJobConfig(*_)
        final error = thrown(Error)
        error.message.contains('No benchmark is set for RNASEQ:ALIGN')
        error.message.contains('fovus.benchmark')
        error.message.contains('ext.benchmark')

        where:
        description               | taskConfig                                  | requestedName
        'it names no benchmark'   | [:]                                         | null
        'its benchmark is blank'  | [ext: [benchmarkingProfileName: ' ']]       | null
        'it names Default'        | [ext: [benchmarkingProfileName: 'Default']] | 'Default'
    }

    def 'a named benchmark with an empty default config should stop with a clear error, not use the workspace default'() {
        given:
        final jobClient = Mock(FovusJobClient)

        when:
        new FovusJobConfig(jobClient, taskWith([ext: [benchmark: 'star-align']]), 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig('star-align', 'p-1', 'RNASEQ:ALIGN') >> '{}\n'
        0 * jobClient.getDefaultJobConfig(*_)
        final error = thrown(Error)
        error.message == '[Fovus] No default job config found'
    }

    def 'a failed default config lookup should stop the task, not use the workspace default'() {
        given:
        final jobClient = Mock(FovusJobClient)

        when:
        new FovusJobConfig(jobClient, taskWith([:]), 'p-1', 'RNASEQ:ALIGN')

        then:
        1 * jobClient.getDefaultJobConfig(null, 'p-1', 'RNASEQ:ALIGN') >> null
        0 * jobClient.getDefaultJobConfig(*_)
        final error = thrown(Error)
        error.message == '[Fovus] No default job config found'
    }

    def 'a default config with no objective should #description'() {
        given:
        final jobClient = Mock(FovusJobClient)
        jobClient.getDefaultJobConfig(*_) >> '''{
            "benchmark": "acme/align",
            "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"]}, "taskConstraints": {}},
            "workload": {"outputFileOption": "include"}
        }'''

        expect:
        payload(new FovusJobConfig(jobClient, taskWith([container: 'ubuntu', ext: ext]), 'p-1', 'RNASEQ:ALIGN'))
                .objective.timeToCostPriorityRatio == ratio

        where:
        description                                 | ext                                | ratio
        'use the default ratio of Fovus'            | [:]                                | '0.5/0.5'
        'keep the ratio the process sets'           | [timeToCostPriorityRatio: '1/0']   | '1/0'
    }

    def 'a job config file benchmark should be kept when no explicit name is set'() {
        given:
        final jobConfigFile = workDir.resolve('job_config.json')
        jobConfigFile.text = '''{
            "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
            "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"], "benchmarkingProfileName": "from-file"}, "taskConstraints": {}},
            "objective": {},
            "workload": {}
        }'''
        final task = taskWith([ext: [jobConfigFile: jobConfigFile.toString()]])

        expect:
        payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.benchmarkingProfileName == 'from-file'
    }

    def 'namesBenchmark should be #expected for #description'() {
        given:
        final jobConfigFile = workDir.resolve('job_config.json')
        jobConfigFile.text = fileJson
        final ext = new LinkedHashMap<String, Object>(settings.ext as Map)
        if (ext.jobConfigFile) ext.jobConfigFile = jobConfigFile.toString()

        expect:
        FovusJobConfig.namesBenchmark(ext, new TaskConfig(settings)) == expected

        where:
        description                               | settings                                           | fileJson                                                                   || expected
        'no setting'                              | [ext: [:]]                                         | '{}'                                                                       || false
        'other settings only'                     | [ext: [maxvCpu: 2]]                                | '{}'                                                                       || false
        'a blank benchmark'                       | [ext: [benchmark: ' ']]                            | '{}'                                                                       || false
        'Default'                                 | [ext: [benchmarkingProfileName: 'Default']]        | '{}'                                                                       || false
        'Default CPU'                             | [ext: [benchmarkingProfileName: 'Default CPU']]    | '{}'                                                                       || true
        'ext.benchmark'                           | [ext: [benchmark: 'star-align']]                   | '{}'                                                                       || true
        'the task config benchmarkingProfileName' | [ext: [:], benchmarkingProfileName: 'star-align']  | '{}'                                                                       || true
        'a job config file with a benchmark'      | [ext: [jobConfigFile: true]]                       | '{"benchmark": "star-align"}'                                              || true
        'an older job config file'                | [ext: [jobConfigFile: true]]                       | '{"constraints": {"jobConstraints": {"benchmarkingProfileName": "star"}}}' || true
        'a job config file with no benchmark'     | [ext: [jobConfigFile: true]]                       | '{}'                                                                       || false
    }

    private String fileJobConstraintBenchmark = ''

    private TaskRun taskWithJobConfigFile(String benchmarkFields, Map ext = [:]) {
        final jobConfigFile = workDir.resolve('exported_job_config.json')
        jobConfigFile.text = """{
            ${benchmarkFields}
            "environment": {"containerized": {"container": "Docker", "version": "20.10.18", "imagePath": "ubuntu"}},
            "constraints": {"jobConstraints": {"supportedCpuArchitectures": ["x86-64"]${fileJobConstraintBenchmark}}, "taskConstraints": {}},
            "objective": {},
            "workload": {}
        }"""
        return taskWith([ext: ext + [jobConfigFile: jobConfigFile.toString()]])
    }

    def 'the top-level benchmark of an exported job config file should become the job benchmark'() {
        given:
        final task = taskWithJobConfigFile('"benchmark": "@workspace/rnaseq:fast",')

        expect:
        payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.benchmarkingProfileName == '@workspace/rnaseq:fast'
    }

    def 'the job constraints benchmark of a job config file should win over its top-level benchmark'() {
        given:
        fileJobConstraintBenchmark = ', "benchmarkingProfileName": "from-constraints"'
        final task = taskWithJobConfigFile('"benchmark": "top-level",')

        expect:
        payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.benchmarkingProfileName == 'from-constraints'
    }

    def 'a job config file with no benchmark should send none'() {
        given:
        final task = taskWithJobConfigFile('')

        expect:
        !payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.containsKey('benchmarkingProfileName')
    }

    def 'ext.benchmark should win over the benchmark of a job config file'() {
        given:
        final task = taskWithJobConfigFile('"benchmark": "top-level",', [benchmark: 'explicit'])

        expect:
        payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.benchmarkingProfileName == 'explicit'
    }

    def 'the benchmark of the job config example the Fovus CLI ships should become the job benchmark'() {
        given: 'fovus_provided_configs/FOVUS_example_job_config_containerized.json of Fovus CLI 2.0.74, the shape the CLI export of a default config has'
        // Without its "keywordSearchInput": [], a list form this plugin's mapping does not read yet.
        final jobConfigFile = workDir.resolve('FOVUS_example_job_config_containerized.json')
        jobConfigFile.text = '''{
  "scheduledAt": "2022-03-31T15:00:00-07:00",
  "benchmark": "default/cpu",
  "environment": {
    "containerized": {
      "container": "Apptainer",
      "version": "1.3.4",
      "imagePath": "shub://GodloveD/lolcow",
      "registryUsername": "",
      "registryPassword": ""
    }
  },
  "constraints": {
    "jobConstraints": {
      "computingDevice": "cpu",
      "supportedCpuArchitectures": [
        "x86-64",
        "arm-64"
      ],
      "isHybridStrategyAllowed": false,
      "isMultiRegionScalingAllowed": true,
      "isMemoryAutoRetryEnabled": false,
      "isMemoryCheckpointingEnabled": false,
      "enableHyperthreading": false,
      "allowPreemptible": false,
      "isResumableWorkload": false,
      "isSubjectToLicenseAvailability": false,
      "isComputeNodeReuseEnabled": false
    },
    "taskConstraints": {
      "minvCpu": 1,
      "maxvCpu": 192,
      "minvCpuMemGiB": 1,
      "minGpu": 0,
      "maxGpu": 0,
      "minGpuMemGiB": 0,
      "storageGiB": 1,
      "walltimeHours": 1,
      "isSingleThreadedTask": false,
      "scalableParallelism": false,
      "parallelismOptimization": false
    }
  },
  "objective": {
    "timeToCostPriorityRatio": "0.9/0.1"
  },
  "workload": {
    "parallelismConfigFiles": [
      "config*/*.adm",
      "input/*.config"
    ],
    "runCommand": "Apptainer exec --bind $PWD:/container_workspace --home /container_workspace --nv [user_options]  [user_cmd_to_run]",
    "outputFileOption": "include",
    "outputFileList": [
      "*"
    ]
  },
  "isPostProcessingIncluded": true,
  "postProcessingInfo": {
    "postProcessingRunCommand": "./post.sh",
    "postProcessingStorageGiB": 1,
    "postProcessingTaskName": "Post Processing",
    "postProcessingWalltimeHours": 1
  },
  "storageConnectors": []
}'''
        final task = taskWith([ext: [jobConfigFile: jobConfigFile.toString()]])

        expect:
        payload(new FovusJobConfig(null, task, null, null)).constraints.jobConstraints.benchmarkingProfileName == 'default/cpu'
    }
}
