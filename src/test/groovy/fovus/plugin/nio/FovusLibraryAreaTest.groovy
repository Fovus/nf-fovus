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

/**
 * The library/ area of Fovus storage: accepted as a path and never written. On the Fovus pipeline host it is read
 * through the mount; on any other machine it is only listed, and no file content is read.
 */
class FovusLibraryAreaTest extends Specification {

    static final String LIBRARY_READ_ONLY = 'The Fovus Library is read-only.'
    static final String READ_OUTSIDE_FOVUS = 'Fovus Library files can only be read inside Fovus. Tasks read them at /fovus-storage/library/.'

    @TempDir
    Path tempDir

    S3Client s3 = Mock()
    S3Transfers transfers = Mock()
    FovusFileSystemProvider provider = new FovusFileSystemProvider()

    /** What the fake CLI prints for each folder it is asked to list; an unknown folder lists as empty. */
    Map<String, String> listings = [:]
    List<String> listed = []

    def setup() {
        FileHelper.providersMap['fovus'] = provider
        provider.libraryMount.root = tempDir.resolve('mount/library')
        provider.libraryMounted = false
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

    private void onPipelineHost() {
        provider.libraryMounted = true
    }

    private void attachListing() {
        provider.attachLibraryLister({ String folder ->
            listed << folder
            return listings.getOrDefault(folder, '[]')
        } as LibraryLister)
    }

    private static String file(String name, long size, String lastModified) {
        return "{\"name\": \"${name}\", \"relativePath\": \"${name}\", \"type\": \"file\", \"size\": ${size}, \"lastModified\": \"${lastModified}\"}"
    }

    private static String folder(String name) {
        return "{\"name\": \"${name}/\", \"relativePath\": \"${name}/\", \"type\": \"folder\", \"size\": null, \"lastModified\": null}"
    }

    private static String listing(String... entries) {
        return '[\n' + entries.join(',\n') + '\n]'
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
    def 'on the pipeline host, a library file should be read through the mount with no S3 call, client attached: #clientAttached'() {
        given:
        onPipelineHost()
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
    def 'on the pipeline host, a library folder should read as a folder through the mount, client attached: #clientAttached'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, a library file should download from the mount with no S3 call'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, a library folder should download from the mount with its files'() {
        given:
        onPipelineHost()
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
    def 'on the pipeline host, a key missing under the mount should not exist and have no attributes, client attached: #clientAttached'() {
        given:
        onPipelineHost()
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
    def 'on the pipeline host, a library read without the mount should fail with the read-inside-Fovus message: #operation'() {
        given:
        onPipelineHost()
        def library = fovus('library/shared/ref.fa')

        when:
        action.call(library, tempDir.resolve('out.fa'))

        then:
        def e = thrown(IOException)
        e.message == READ_OUTSIDE_FOVUS

        where:
        operation           | action
        'readAttributes'    | { Path inLibrary, Path onDisk -> Files.readAttributes(inLibrary, BasicFileAttributes) }
        'newInputStream'    | { Path inLibrary, Path onDisk -> Files.newInputStream(inLibrary) }
        'newByteChannel'    | { Path inLibrary, Path onDisk -> Files.newByteChannel(inLibrary) }
        'download'          | { Path inLibrary, Path onDisk -> inLibrary.fileSystem.provider().download(inLibrary, onDisk) }
        'checkAccess READ'  | { Path inLibrary, Path onDisk -> inLibrary.fileSystem.provider().checkAccess(inLibrary, AccessMode.READ) }
    }

    @Unroll
    def 'on the pipeline host, exists without the mount should throw with the message rather than report a missing file: #route'() {
        given:
        onPipelineHost()
        def library = fovus('library/shared/ref.fa')

        when:
        check.call(library)

        then:
        def e = thrown(IllegalStateException)
        e.message == READ_OUTSIDE_FOVUS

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
    def 'on the pipeline host, a library folder should list through the mount as library paths with no S3 call, client attached: #clientAttached'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, the library area root should list its folders through the mount'() {
        given:
        onPipelineHost()
        mountFile('shared/ref.fa', 'ACGT')

        when:
        def entries = Files.newDirectoryStream(fovus('library')).withCloseable { it.toList() }

        then:
        entries*.toString() == ['/fovus-storage/library/shared']
    }

    def 'on the pipeline host, listing a library folder that is missing or is a file should fail like a local folder'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, listing a library folder without the mount should fail with the read-inside-Fovus message'() {
        given:
        onPipelineHost()

        when:
        Files.newDirectoryStream(fovus('library/shared'))

        then:
        def e = thrown(IOException)
        e.message == READ_OUTSIDE_FOVUS
    }

    @Unroll
    def 'on the pipeline host, a library key that climbs out of the mount should not be found: #operation'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, a library key that climbs out of the mount should not exist'() {
        given:
        onPipelineHost()
        mountFile('shared/ref.fa', 'ACGT')
        Files.writeString(tempDir.resolve('mount/secret.txt'), 'secret')

        expect:
        !Files.exists(fovus('library/../secret.txt'))
    }

    @Unroll
    def 'on the pipeline host, a library file should be uploaded from the mount to a writable area with no S3 read: #route'() {
        given:
        onPipelineHost()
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

    def 'on the pipeline host, a library file should not be uploaded into jobs or library'() {
        given:
        onPipelineHost()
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

    def 'outside Fovus, a library file should get its existence, size and date from the listing, with no S3 call or local read'() {
        given:
        attachClient()
        attachListing()
        listings['/fovus-storage/library/shared/'] = listing(folder('index'), file('ref.fa', 3_100_000_000L, '2026-11-30T08:15:00Z'))
        mountFile('shared/ref.fa', 'a local copy that must not be read')
        def library = fovus('library/shared/ref.fa')

        when:
        def exists = Files.exists(library)
        def regularFile = Files.isRegularFile(library)
        def size = Files.size(library)
        def modifiedTime = Files.getLastModifiedTime(library)
        provider.checkAccess(library, AccessMode.READ)

        then:
        exists
        regularFile
        size == 3_100_000_000L
        modifiedTime.toInstant().toString() == '2026-11-30T08:15:00Z'
        listed == ['/fovus-storage/library/shared/']
        0 * s3._
        0 * transfers._
    }

    def 'outside Fovus, a library folder should read as a folder from its parent listing'() {
        given:
        attachListing()
        listings['/fovus-storage/library/'] = listing(folder('shared'))
        listings['/fovus-storage/library/shared/'] = listing(folder('index'), file('ref.fa', 4, '2026-11-30T08:15:00Z'))

        expect:
        Files.isDirectory(fovus('library/shared'))
        Files.isDirectory(fovus('library/shared/index'))
        Files.size(fovus('library/shared/index')) == 0
        listed == ['/fovus-storage/library/', '/fovus-storage/library/shared/']
    }

    def 'outside Fovus, an exact file should take precedence over a folder of the same name, as in the CLI'() {
        given:
        attachListing()
        listings['/fovus-storage/library/shared/'] = listing(folder('ref'), file('ref', 4, '2026-11-30T08:15:00Z'))

        expect:
        Files.isRegularFile(fovus('library/shared/ref'))
        Files.size(fovus('library/shared/ref')) == 4
    }

    def 'outside Fovus, a library folder should list as library paths, and its files read from that one listing'() {
        given:
        attachListing()
        listings['/fovus-storage/library/shared/'] = listing(folder('index'), file('notes.txt', 1, '2026-11-30T08:15:00Z'),
                                                             file('ref.fa', 4, '2026-11-30T08:15:00Z'))

        when:
        def all = Files.newDirectoryStream(fovus('library/shared')).withCloseable { it.toList() }
        def fasta = Files.newDirectoryStream(fovus('library/shared'), { Path entry -> entry.fileName.toString().endsWith('.fa') } as DirectoryStream.Filter<Path>)
                .withCloseable { it.toList() }
        def sizes = all.findAll { Files.isRegularFile(it) }.collect { Files.size(it) }

        then:
        all*.toString() == ['/fovus-storage/library/shared/index', '/fovus-storage/library/shared/notes.txt', '/fovus-storage/library/shared/ref.fa']
        all.every { it instanceof FovusPath && (it as FovusPath).fileType == 'library' }
        fasta*.toString() == ['/fovus-storage/library/shared/ref.fa']
        sizes == [1L, 4L]
        listed == ['/fovus-storage/library/shared/']
    }

    def 'outside Fovus, the library area root should list its folders'() {
        given:
        attachListing()
        listings['/fovus-storage/library/'] = listing(folder('shared'))

        when:
        def entries = Files.newDirectoryStream(fovus('library')).withCloseable { it.toList() }

        then:
        entries*.toString() == ['/fovus-storage/library/shared']
    }

    def 'outside Fovus, a missing library path should not exist, and listing a missing folder or a file should fail like a local folder'() {
        given:
        attachListing()
        listings['/fovus-storage/library/'] = listing(folder('shared'))
        listings['/fovus-storage/library/shared/'] = listing(file('ref.fa', 4, '2026-11-30T08:15:00Z'))

        expect:
        !Files.exists(fovus('library/shared/missing.fa'))
        !fovus('library/shared/missing.fa').fileSystem.provider().exists(fovus('library/shared/missing.fa'))

        when:
        Files.readAttributes(fovus('library/shared/missing.fa'), BasicFileAttributes)

        then:
        thrown(NoSuchFileException)

        when:
        provider.checkAccess(fovus('library/shared/missing.fa'))

        then:
        thrown(NoSuchFileException)

        when:
        Files.newDirectoryStream(fovus('library/absent'))

        then:
        thrown(NoSuchFileException)

        when:
        Files.newDirectoryStream(fovus('library/shared/ref.fa'))

        then:
        thrown(NotDirectoryException)
    }

    @Unroll
    def 'outside Fovus, reading the content of a library file should fail with the exact message, with no S3 call or local read: #operation'() {
        given:
        attachClient()
        attachListing()
        listings['/fovus-storage/library/shared/'] = listing(file('ref.fa', 4, '2026-11-30T08:15:00Z'))
        mountFile('shared/ref.fa', 'ACGT')

        when:
        action.call(fovus('library/shared/ref.fa'), fovus('files/out/ref.fa'), tempDir.resolve('ref.fa'))

        then:
        def e = thrown(IOException)
        e.message == READ_OUTSIDE_FOVUS
        !Files.exists(tempDir.resolve('ref.fa'))
        0 * s3._
        0 * transfers._

        where:
        operation                        | action
        'Files.readString'               | { Path inLibrary, Path inFiles, Path onDisk -> Files.readString(inLibrary) }
        'newInputStream'                 | { Path inLibrary, Path inFiles, Path onDisk -> Files.newInputStream(inLibrary) }
        'newByteChannel'                 | { Path inLibrary, Path inFiles, Path onDisk -> Files.newByteChannel(inLibrary) }
        'download'                       | { Path inLibrary, Path inFiles, Path onDisk -> inLibrary.fileSystem.provider().download(inLibrary, onDisk) }
        'Files.copy to a local file'     | { Path inLibrary, Path inFiles, Path onDisk -> FileHelper.copyPath(inLibrary, onDisk) }
        'Files.copy to files/'           | { Path inLibrary, Path inFiles, Path onDisk -> Files.copy(inLibrary, inFiles, StandardCopyOption.REPLACE_EXISTING) }
        'provider upload to files/'      | { Path inLibrary, Path inFiles, Path onDisk -> inLibrary.fileSystem.provider().upload(inLibrary, inFiles) }
    }

    def 'outside Fovus, a library read should be refused even before the listing is attached'() {
        when:
        Files.newInputStream(fovus('library/shared/ref.fa'))

        then:
        def e = thrown(IOException)
        e.message == READ_OUTSIDE_FOVUS
    }

    @Unroll
    def 'outside Fovus, exists before the listing is attached should throw the reason rather than report a missing file: #route'() {
        when:
        check.call(fovus('library/shared/ref.fa'))

        then:
        def e = thrown(IllegalStateException)
        e.message == FovusFileSystemProvider.LIBRARY_NOT_ATTACHED_MESSAGE

        where:
        route                                                     | check
        'Files.exists'                                            | { Path inLibrary -> Files.exists(inLibrary) }
        'provider exists, as Files.exists on JDK 20+'             | { Path inLibrary -> inLibrary.fileSystem.provider().exists(inLibrary) }
        'checkAccess with no mode, as Files.exists on JDK 17-19'  | { Path inLibrary -> inLibrary.fileSystem.provider().checkAccess(inLibrary) }
    }

    @Unroll
    def 'outside Fovus, exists should throw the listing failure rather than report a missing file: #route'() {
        given:
        provider.attachLibraryLister({ String folder -> throw new IOException('Unable to list /fovus-storage/library/shared/ with the Fovus CLI: not signed in') } as LibraryLister)

        when:
        check.call(fovus('library/shared/ref.fa'))

        then:
        def e = thrown(IllegalStateException)
        e.message == 'Unable to list /fovus-storage/library/shared/ with the Fovus CLI: not signed in'

        where:
        route                                                     | check
        'Files.exists'                                            | { Path inLibrary -> Files.exists(inLibrary) }
        'provider exists, as Files.exists on JDK 20+'             | { Path inLibrary -> inLibrary.fileSystem.provider().exists(inLibrary) }
        'checkAccess with no mode, as Files.exists on JDK 17-19'  | { Path inLibrary -> inLibrary.fileSystem.provider().checkAccess(inLibrary) }
    }

    def 'outside Fovus, a library key that climbs out of the Library should not be found or listed'() {
        given:
        attachListing()

        when:
        def exists = Files.exists(fovus('library/../secret.txt'))
        Files.readAttributes(fovus('library/shared/../../secret.txt'), BasicFileAttributes)

        then:
        !exists
        thrown(NoSuchFileException)
        listed.isEmpty()
    }

    def 'outside Fovus, a notice the CLI prints before the listing should be skipped'() {
        given:
        attachListing()
        listings['/fovus-storage/library/shared/'] = 'A new version of Fovus CLI is available.\n' + listing(file('ref.fa', 4, '2026-11-30T08:15:00.123Z'))

        expect:
        Files.size(fovus('library/shared/ref.fa')) == 4
        Files.getLastModifiedTime(fovus('library/shared/ref.fa')).toInstant().toString() == '2026-11-30T08:15:00.123Z'
    }

    def 'outside Fovus, a listing that is not a JSON array should fail with the folder it was listing'() {
        given:
        attachListing()
        listings['/fovus-storage/library/shared/'] = output

        when:
        Files.readAttributes(fovus('library/shared/ref.fa'), BasicFileAttributes)

        then:
        def e = thrown(IOException)
        e.message == "Unable to read the Fovus CLI's listing of /fovus-storage/library/shared/"

        where:
        output << ['not json', '{"name": "ref.fa"}', '[{"name": "ref.fa", "type": "file", "size": 4, "lastModified": "yesterday"}]', '["ref.fa"]']
    }
}
