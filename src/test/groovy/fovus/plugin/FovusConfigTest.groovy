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
}
