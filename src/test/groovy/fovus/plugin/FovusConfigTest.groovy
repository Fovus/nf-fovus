package fovus.plugin

import spock.lang.Specification

class FovusConfigTest extends Specification {

    def 'a single-arg config should have an inert, unconfigured auth block'() {
        when:
        def config = new FovusConfig([pipelineName: 'test-pipeline'])

        then:
        config.auth != null
        !config.auth.isConfigured()
    }

    def 'the two-arg constructor should carry the given auth config through'() {
        given:
        def authConfig = new FovusAuthConfig([email: 'automation@corp.com', personalAccessToken: 'pat-value'],
                                              'secrets.FOVUS_EMAIL', 'secrets.FOVUS_PAT')

        when:
        def config = new FovusConfig([pipelineName: 'test-pipeline'], authConfig)

        then:
        config.auth.is(authConfig)
        config.auth.isConfigured()
    }

    def 'a null auth argument should fall back to an inert auth block'() {
        when:
        def config = new FovusConfig([pipelineName: 'test-pipeline'], null)

        then:
        config.auth != null
        !config.auth.isConfigured()
    }

    def 'pipelineName is still required regardless of auth'() {
        when:
        new FovusConfig([:], null)

        then:
        thrown(IllegalArgumentException)
    }

    def 'a pipeline name should be #description'() {
        expect:
        FovusConfig.resolvePipelineName(name, isHostedMode, 'p-1') == expected

        where:
        description                                     | name          | isHostedMode | expected
        'the configured one on a local run'             | 'my-pipeline' | false        | 'my-pipeline'
        'the configured one on a hosted run'            | 'my-pipeline' | true         | 'my-pipeline'
        'the pipeline ID on a hosted run without one'   | null          | true         | 'p-1'
        'the pipeline ID on a hosted run with it empty' | ''            | true         | 'p-1'
    }

    def 'a pipeline name should be required on #description'() {
        when:
        FovusConfig.resolvePipelineName(null, isHostedMode, pipelineId)

        then:
        thrown(IllegalArgumentException)

        where:
        description                          | isHostedMode | pipelineId
        'a local run'                        | false        | 'p-1'
        'a hosted run without a pipeline ID' | true        | null
    }

    def 'benchmark #benchmark with preset #preset should be read as #expectedBenchmark and #expectedPreset'() {
        when:
        def config = new FovusConfig([pipelineName: 'test-pipeline', benchmark: benchmark, preset: preset])

        then:
        config.benchmark == expectedBenchmark
        config.preset == expectedPreset

        where:
        benchmark                             | preset             || expectedBenchmark   | expectedPreset
        'acme/rnaseq'                         | null               || 'acme/rnaseq'       | null
        'acme/rnaseq'                         | ' fast '           || 'acme/rnaseq'       | 'fast'
        'acme/rnaseq'                         | ' '                || 'acme/rnaseq'       | null
        'acme/rnaseq:fast'                    | null               || 'acme/rnaseq'       | 'fast'
        '@workspace/rnaseq : @personal/fast'  | null               || '@workspace/rnaseq' | '@personal/fast'
        null                                  | null               || null                | null
    }

    def 'a preset that #description should stop with a clear error'() {
        when:
        new FovusConfig([pipelineName: 'test-pipeline'] + settings)

        then:
        def error = thrown(IllegalArgumentException)
        error.message.contains(expectedMessage)

        where:
        description              | settings                                      || expectedMessage
        'has no benchmark'       | [preset: 'fast']                              || '`fovus.preset` needs `fovus.benchmark`'
        'is given twice'         | [benchmark: 'rnaseq:fast', preset: 'cheap']   || 'not in both'
        'is empty after a colon' | [benchmark: 'rnaseq:']                        || 'has no preset after the colon'
        'has no name before it'  | [benchmark: ':fast']                          || 'needs `fovus.benchmark`'
    }

    def 'benchmark should be trimmed, and blank or absent should become null'() {
        expect:
        new FovusConfig([pipelineName: 'test-pipeline'] + extra).benchmark == expected

        where:
        extra                          | expected
        [benchmark: 'acme/rnaseq']     | 'acme/rnaseq'
        [benchmark: '  acme/rnaseq  '] | 'acme/rnaseq'
        [benchmark: '  ']              | null
        [:]                            | null
    }

    def 'shareWithAdministrators should default to false when unset'() {
        expect:
        !new FovusConfig([pipelineName: 'test-pipeline']).shareWithAdministrators
    }

    def 'shareWithAdministrators should be true when set to true'() {
        expect:
        new FovusConfig([pipelineName: 'test-pipeline', shareWithAdministrators: true]).shareWithAdministrators
    }

    def 'shareWithAdministrators should reject a non-boolean value'() {
        when:
        new FovusConfig([pipelineName: 'test-pipeline', shareWithAdministrators: 'yes'])

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('fovus.shareWithAdministrators')
    }
}
