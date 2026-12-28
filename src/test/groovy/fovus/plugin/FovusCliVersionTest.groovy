package fovus.plugin

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import fovus.plugin.pipeline.FovusPipelineClient
import org.slf4j.LoggerFactory
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class FovusCliVersionTest extends Specification {

    @TempDir
    Path tempDir

    private ListAppender<ILoggingEvent> log
    private Logger logger
    private Level levelBefore

    private static class CountingClient extends FovusPipelineClient {
        int starts = 0

        @Override
        protected CliExecutionResult runCli(List<String> command, Map<String, String> env) {
            starts++
            return super.runCli(command, env)
        }
    }

    def setup() {
        FovusCliVersion.resetForTest()
        logger = LoggerFactory.getLogger(FovusCliVersion.name) as Logger
        levelBefore = logger.level
        logger.level = Level.WARN
        log = new ListAppender<ILoggingEvent>()
        log.start()
        logger.addAppender(log)
    }

    def cleanup() {
        logger.detachAppender(log)
        logger.level = levelBefore
    }

    def 'requireMinimum should reject a CLI older than the minimum, naming both versions, the path and the upgrade command, and again on a second call without starting the CLI'() {
        given:
        def config = FakeFovusCli.printing(tempDir, 'fovus, version 2.0.77')
        def client = new CountingClient()

        when:
        FovusCliVersion.requireMinimum(client, config)

        then:
        def first = thrown(RuntimeException)
        first.message.contains('version 2.0.77')
        first.message.contains('2.0.78 or later')
        first.message.contains(config.cliPath)
        first.message.contains('pip install --upgrade fovus')

        when:
        FovusCliVersion.requireMinimum(client, config)

        then:
        thrown(RuntimeException)
        client.starts == 1
    }

    def 'requireMinimum should accept #output and not start the CLI on a second call'() {
        given:
        def config = FakeFovusCli.printing(tempDir, output)
        def client = new CountingClient()

        when:
        FovusCliVersion.requireMinimum(client, config)
        FovusCliVersion.requireMinimum(client, config)

        then:
        noExceptionThrown()
        client.starts == 1

        where:
        output << ['fovus, version 2.0.78', 'fovus, version 2.1.0', 'fovus, version 200.0.0.dev']
    }

    def 'requireMinimum should warn once and return when the CLI version cannot be read: #description'() {
        given:
        def config = FakeFovusCli.printing(tempDir, output, exitCode)
        def client = new CountingClient()

        when:
        FovusCliVersion.requireMinimum(client, config)
        FovusCliVersion.requireMinimum(client, config)

        then:
        noExceptionThrown()
        client.starts == 1
        log.list.size() == 1
        log.list[0].formattedMessage.startsWith('[FOVUS] Cannot read the Fovus CLI version')

        where:
        description    | output                | exitCode
        'no output'    | ''                    | 0
        'no version'   | 'command not found'   | 0
        'one number'   | 'fovus, version 2'    | 0
        'exit code 1'  | 'fovus, version 2.0.1' | 1
    }

    def 'requireMinimum should warn and return when the CLI cannot be started'() {
        when:
        FovusCliVersion.requireMinimum(new FovusPipelineClient(), FakeFovusCli.missing(tempDir))

        then:
        noExceptionThrown()
        log.list.size() == 1
        log.list[0].formattedMessage.startsWith('[FOVUS] Cannot read the Fovus CLI version')
    }

    def 'readCliVersion should return the CLI output, trimmed'() {
        expect:
        new FovusPipelineClient().readCliVersion(FakeFovusCli.printing(tempDir, 'fovus, version 2.0.77')) ==
                'fovus, version 2.0.77'
    }

    def 'readCliVersion should return null on a non-zero exit or when the CLI cannot be started'() {
        expect:
        new FovusPipelineClient().readCliVersion(FakeFovusCli.printing(tempDir, 'boom', 1)) == null
        new FovusPipelineClient().readCliVersion(FakeFovusCli.missing(tempDir)) == null
    }
}
