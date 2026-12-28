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
import java.nio.file.DirectoryStream
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.NotDirectoryException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes

/** The library/ area of Fovus storage: accepted as a path, read through the mount, and never written. */
class FovusLibraryAreaTest extends Specification {

    static final String LIBRARY_READ_ONLY = 'The Fovus Library is read-only.'
    static final String MOUNT_MESSAGE = 'read through the Fovus storage mount'

    @TempDir
    Path tempDir

    S3Client s3 = Mock()
    S3Transfers transfers = Mock()
    FovusFileSystemProvider provider = new FovusFileSystemProvider()

    def setup() {
        FileHelper.providersMap['fovus'] = provider
        provider.libraryMount.root = tempDir.resolve('mount/library')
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

    private void mountFile(String key, String content) {
        def file = provider.libraryMount.root.resolve(key)
        Files.createDirectories(file.parent)
        Files.writeString(file, content)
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

    def 'a refused write should carry the exact read-only message'() {
        when:
        Files.newOutputStream(fovus('library/shared/ref.fa'))

        then:
        def e = thrown(AccessDeniedException)
        e.reason == LIBRARY_READ_ONLY
    }

    def 'a write to library/ should be refused before an S3 client is attached'() {
        when:
        Files.newOutputStream(fovus('library/x'))

        then:
        def e = thrown(AccessDeniedException)
        e.message.contains(LIBRARY_READ_ONLY)
    }

    @Unroll
    def 'a write to library/ should be refused before an S3 client is attached: #operation'() {
        when:
        action.call(fovus('library/shared/ref.fa'), fovus('files/data/in.txt'))

        then:
        def e = thrown(AccessDeniedException)
        e.message.contains(LIBRARY_READ_ONLY)

        where:
        operation                   | action
        'newByteChannel for WRITE'  | { Path inLibrary, Path inFiles -> Files.newByteChannel(inLibrary, StandardOpenOption.WRITE) }
        'delete'                    | { Path inLibrary, Path inFiles -> Files.delete(inLibrary) }
        'copy target'               | { Path inLibrary, Path inFiles -> Files.copy(inFiles, inLibrary) }
        'newByteChannel for APPEND' | { Path inLibrary, Path inFiles -> Files.newByteChannel(inLibrary, StandardOpenOption.APPEND) }
        'createDirectory'           | { Path inLibrary, Path inFiles -> Files.createDirectory(inLibrary) }
        'move source'               | { Path inLibrary, Path inFiles -> Files.move(inLibrary, inFiles) }
        'move target'               | { Path inLibrary, Path inFiles -> Files.move(inFiles, inLibrary) }
    }

    @Unroll
    def 'a library file should be read through the mount with no S3 call, client attached: #clientAttached'() {
        given:
        if (clientAttached) attachClient()
        mountFile('shared/ref.fa', 'ACGT')
        def library = fovus('library/shared/ref.fa')

        when:
        def exists = Files.exists(library)
        def regularFile = Files.isRegularFile(library)
        def size = Files.size(library)
        def modifiedTime = Files.getLastModifiedTime(library)
        def content = Files.readString(library)
        def streamed = Files.newInputStream(library).withCloseable { it.text }
        provider.checkAccess(library, AccessMode.READ)

        then:
        exists
        regularFile
        size == 4
        modifiedTime == Files.getLastModifiedTime(provider.libraryMount.root.resolve('shared/ref.fa'))
        content == 'ACGT'
        streamed == 'ACGT'
        0 * s3._
        0 * transfers._

        where:
        clientAttached << [true, false]
    }

    @Unroll
    def 'a library folder should read as a folder through the mount, client attached: #clientAttached'() {
        given:
        if (clientAttached) attachClient()
        mountFile('shared/ref.fa', 'ACGT')

        when:
        def directory = Files.isDirectory(fovus('library/shared'))
        def size = Files.size(fovus('library/shared'))

        then:
        directory
        size == 0
        0 * s3._
        0 * transfers._

        where:
        clientAttached << [true, false]
    }

    def 'a library file should download from the mount with no S3 call'() {
        given:
        attachClient()
        mountFile('shared/ref.fa', 'ACGT')
        def local = tempDir.resolve('ref.fa')

        when:
        provider.download(fovus('library/shared/ref.fa'), local)

        then:
        Files.readString(local) == 'ACGT'
        0 * s3._
        0 * transfers._
    }

    def 'a library folder should download from the mount with its files'() {
        given:
        mountFile('shared/ref.fa', 'ACGT')
        mountFile('shared/index/ref.fai', 'ref\t4')
        def local = tempDir.resolve('shared')

        when:
        provider.download(fovus('library/shared'), local)

        then:
        Files.readString(local.resolve('ref.fa')) == 'ACGT'
        Files.readString(local.resolve('index/ref.fai')) == 'ref\t4'
    }

    @Unroll
    def 'a key missing under the mount should not exist and have no attributes, client attached: #clientAttached'() {
        given:
        if (clientAttached) attachClient()
        mountFile('shared/ref.fa', 'ACGT')
        def missing = fovus('library/shared/missing.fa')

        when:
        def exists = Files.exists(missing)
        Files.readAttributes(missing, BasicFileAttributes)

        then:
        !exists
        thrown(NoSuchFileException)
        0 * s3._
        0 * transfers._

        where:
        clientAttached << [true, false]
    }

    @Unroll
    def 'a library read without the mount should fail with the mount path: #operation'() {
        given:
        def library = fovus('library/shared/ref.fa')

        when:
        action.call(library, tempDir.resolve('out.fa'))

        then:
        def e = thrown(IOException)
        e.message.contains(provider.libraryMount.root.toString())
        e.message.contains(MOUNT_MESSAGE)

        where:
        operation           | action
        'readAttributes'    | { Path inLibrary, Path onDisk -> Files.readAttributes(inLibrary, BasicFileAttributes) }
        'newInputStream'    | { Path inLibrary, Path onDisk -> Files.newInputStream(inLibrary) }
        'newByteChannel'    | { Path inLibrary, Path onDisk -> Files.newByteChannel(inLibrary) }
        'download'          | { Path inLibrary, Path onDisk -> inLibrary.fileSystem.provider().download(inLibrary, onDisk) }
        'checkAccess READ'  | { Path inLibrary, Path onDisk -> inLibrary.fileSystem.provider().checkAccess(inLibrary, AccessMode.READ) }
    }

    @Unroll
    def 'exists without the mount should throw with the mount path rather than report a missing file: #route'() {
        given:
        def library = fovus('library/shared/ref.fa')

        when:
        check.call(library)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains(provider.libraryMount.root.toString())
        e.message.contains(MOUNT_MESSAGE)

        where:
        route                                                     | check
        'Files.exists'                                            | { Path inLibrary -> Files.exists(inLibrary) }
        'provider exists, as Files.exists on JDK 20+'             | { Path inLibrary -> inLibrary.fileSystem.provider().exists(inLibrary) }
        'checkAccess with no mode, as Files.exists on JDK 17-19'  | { Path inLibrary -> inLibrary.fileSystem.provider().checkAccess(inLibrary) }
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

    @Unroll
    def 'a library folder should list through the mount as library paths with no S3 call, client attached: #clientAttached'() {
        given:
        if (clientAttached) attachClient()
        mountFile('shared/ref.fa', 'ACGT')
        mountFile('shared/notes.txt', 'n')
        mountFile('shared/index/ref.fai', 'ref')

        when:
        def all = Files.newDirectoryStream(fovus('library/shared')).withCloseable { it.toList() }
        def fasta = Files.newDirectoryStream(fovus('library/shared'), { Path entry -> entry.fileName.toString().endsWith('.fa') } as DirectoryStream.Filter<Path>)
                .withCloseable { it.toList() }

        then:
        all*.toString().sort() == ['/fovus-storage/library/shared/index', '/fovus-storage/library/shared/notes.txt', '/fovus-storage/library/shared/ref.fa']
        all.every { it instanceof FovusPath && (it as FovusPath).fileType == 'library' }
        fasta*.toString() == ['/fovus-storage/library/shared/ref.fa']
        0 * s3._
        0 * transfers._

        where:
        clientAttached << [true, false]
    }

    def 'the library area root should list its folders through the mount'() {
        given:
        mountFile('shared/ref.fa', 'ACGT')

        when:
        def entries = Files.newDirectoryStream(fovus('library')).withCloseable { it.toList() }

        then:
        entries*.toString() == ['/fovus-storage/library/shared']
    }

    def 'listing a library folder that is missing or is a file should fail like a local folder'() {
        given:
        mountFile('shared/ref.fa', 'ACGT')

        when:
        Files.newDirectoryStream(fovus('library/absent'))

        then:
        thrown(NoSuchFileException)

        when:
        Files.newDirectoryStream(fovus('library/shared/ref.fa'))

        then:
        thrown(NotDirectoryException)
    }

    def 'listing a library folder without the mount should fail with the mount path'() {
        when:
        Files.newDirectoryStream(fovus('library/shared'))

        then:
        def e = thrown(IOException)
        e.message.contains(provider.libraryMount.root.toString())
        e.message.contains(MOUNT_MESSAGE)
    }

    @Unroll
    def 'a library key that climbs out of the mount should not be found: #operation'() {
        given:
        mountFile('shared/ref.fa', 'ACGT')
        Files.writeString(tempDir.resolve('mount/secret.txt'), 'secret')
        def escaping = fovus('library/../secret.txt')

        when:
        action.call(escaping)

        then:
        thrown(NoSuchFileException)

        where:
        operation        | action
        'readAttributes' | { Path path -> Files.readAttributes(path, BasicFileAttributes) }
        'newInputStream' | { Path path -> Files.newInputStream(path) }
    }

    def 'a library key that climbs out of the mount should not exist'() {
        given:
        mountFile('shared/ref.fa', 'ACGT')
        Files.writeString(tempDir.resolve('mount/secret.txt'), 'secret')

        expect:
        !Files.exists(fovus('library/../secret.txt'))
    }

    @Unroll
    def 'a library file should be uploaded from the mount to a writable area with no S3 read: #route'() {
        given:
        attachClient()
        mountFile('shared/ref.fa', 'ACGT')
        def uploaded = []
        def library = fovus('library/shared/ref.fa')
        def target = fovus('files/out/ref.fa')

        when:
        action.call(library, target)

        then:
        1 * transfers.uploadFile(_ as Path, 'files/out/ref.fa') >> { Path file, String key -> uploaded << file.text }
        0 * transfers._
        0 * s3.getObject(*_)
        0 * s3.listObjectsV2(*_)
        uploaded == ['ACGT']

        where:
        route                            | action
        'provider upload'                | { Path from, Path to -> from.fileSystem.provider().upload(from, to, StandardCopyOption.REPLACE_EXISTING) }
        'Files.copy between fovus paths' | { Path from, Path to -> Files.copy(from, to, StandardCopyOption.REPLACE_EXISTING) }
    }

    def 'a library file should not be uploaded into jobs or library'() {
        given:
        attachClient()
        mountFile('shared/ref.fa', 'ACGT')

        when:
        Files.copy(fovus('library/shared/ref.fa'), fovus(target), StandardCopyOption.REPLACE_EXISTING)

        then:
        thrown(AccessDeniedException)
        0 * transfers._

        where:
        target << ['jobs/j-1/ref.fa', 'library/shared/copy.fa']
    }
}
