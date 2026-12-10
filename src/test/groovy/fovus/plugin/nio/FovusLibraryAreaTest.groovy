package fovus.plugin.nio

import fovus.plugin.s3.FovusS3Client
import fovus.plugin.s3.S3Transfers
import fovus.plugin.util.FovusPathFactory
import nextflow.file.FileHelper
import software.amazon.awssdk.services.s3.S3Client
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Unroll

import java.nio.file.AccessDeniedException
import java.nio.file.AccessMode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption

/** The library/ area of Fovus storage: accepted as a path, and never written. */
class FovusLibraryAreaTest extends Specification {

    static final String LIBRARY_READ_ONLY = 'Fovus storage library/ is read-only'

    @TempDir
    Path tempDir

    S3Client s3 = Mock()
    S3Transfers transfers = Mock()
    FovusFileSystemProvider provider = new FovusFileSystemProvider()

    def setup() {
        FileHelper.providersMap['fovus'] = provider
    }

    def cleanup() {
        FileHelper.providersMap.remove('fovus')
    }

    private static Path fovus(String path) {
        return FileHelper.asPath(new URI(null, null, "fovus:///fovus-storage/${path}".toString(), null, null))
    }

    private void attachClient() {
        provider.attachS3Client(new FovusS3Client(s3, s3, transfers, 'bucket', 'pipelines/p-1-user/', null))
    }

    def 'a library path should parse and print as a fovus-storage path'() {
        when:
        def path = FovusPathFactory.create('fovus:///fovus-storage/library/shared/ref.fa')

        then:
        path instanceof FovusPath
        (path as FovusPath).fileType == 'library'
        path.toString() == '/fovus-storage/library/shared/ref.fa'
        path.toUri().toString() == 'fovus:///fovus-storage/library/shared/ref.fa'
    }

    def 'the library file system should be read-only'() {
        expect:
        fovus('library/x').fileSystem.isReadOnly()
    }

    def 'a path in an unknown area should name library among the accepted areas'() {
        when:
        fovus('other/x')

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains("'files', 'jobs', 'pipelines', 'library' or 'shared'")
    }

    @Unroll
    def 'a write to library/ should be refused as read-only before calling S3: #operation'() {
        given:
        attachClient()
        def library = fovus('library/shared/ref.fa')
        def other = fovus('files/data/in.txt')
        def local = Files.writeString(tempDir.resolve('in.txt'), 'x')

        when:
        action.call(library, other, local)

        then:
        def e = thrown(AccessDeniedException)
        e.message.contains(LIBRARY_READ_ONLY)
        0 * s3._
        0 * transfers._

        where:
        operation                      | action
        'newOutputStream'              | { Path inLibrary, Path inFiles, Path onDisk -> Files.newOutputStream(inLibrary) }
        'newByteChannel for WRITE'     | { Path inLibrary, Path inFiles, Path onDisk -> Files.newByteChannel(inLibrary, StandardOpenOption.WRITE) }
        'newByteChannel for APPEND'    | { Path inLibrary, Path inFiles, Path onDisk -> Files.newByteChannel(inLibrary, StandardOpenOption.APPEND) }
        'createDirectory'              | { Path inLibrary, Path inFiles, Path onDisk -> Files.createDirectory(inLibrary) }
        'upload'                       | { Path inLibrary, Path inFiles, Path onDisk -> inLibrary.fileSystem.provider().upload(onDisk, inLibrary) }
        'copy target'                  | { Path inLibrary, Path inFiles, Path onDisk -> Files.copy(inFiles, inLibrary) }
        'move target'                  | { Path inLibrary, Path inFiles, Path onDisk -> Files.move(inFiles, inLibrary) }
        'move source'                  | { Path inLibrary, Path inFiles, Path onDisk -> Files.move(inLibrary, inFiles) }
        'delete'                       | { Path inLibrary, Path inFiles, Path onDisk -> Files.delete(inLibrary) }
        'delete of the area root'      | { Path inLibrary, Path inFiles, Path onDisk -> Files.delete(inLibrary.fileSystem.getPath('/fovus-storage/library')) }
        'move source, the area root'   | { Path inLibrary, Path inFiles, Path onDisk -> Files.move(inLibrary.fileSystem.getPath('/fovus-storage/library'), inFiles) }
    }

    def 'a write to library/ should be refused before an S3 client is attached'() {
        when:
        Files.newOutputStream(fovus('library/x'))

        then:
        def e = thrown(AccessDeniedException)
        e.message.contains(LIBRARY_READ_ONLY)
    }

    def 'creating the library area root should do nothing, as for jobs'() {
        when:
        Files.createDirectory(fovus('library'))

        then:
        noExceptionThrown()
        0 * s3._
    }

    def 'checkAccess for WRITE should fail on a library path and the area root'() {
        given:
        attachClient()

        when:
        provider.checkAccess(fovus('library/shared/ref.fa'), AccessMode.WRITE)

        then:
        def e = thrown(AccessDeniedException)
        e.message.contains(LIBRARY_READ_ONLY)

        when:
        provider.checkAccess(fovus('library'), AccessMode.READ, AccessMode.WRITE)

        then:
        thrown(AccessDeniedException)
        0 * s3._
    }

    def 'canUpload should refuse a library target'() {
        given:
        def source = Files.writeString(tempDir.resolve('in.txt'), 'x')

        expect:
        !provider.canUpload(source, fovus('library/x'))
        provider.canUpload(source, fovus('files/x'))
    }
}
