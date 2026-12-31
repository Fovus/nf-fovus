package fovus.plugin.storage

import fovus.plugin.nio.FovusFileSystemProvider
import fovus.plugin.nio.FovusPath
import fovus.plugin.nio.LibraryLister
import fovus.plugin.nio.StorageTestSupport
import fovus.plugin.s3.FovusS3Client
import fovus.plugin.s3.FovusStorageCredentialsSource
import fovus.plugin.s3.S3Entry
import fovus.plugin.s3.StorageCredentialsException
import nextflow.exception.AbortOperationException
import spock.lang.Specification

import java.nio.file.AccessDeniedException
import java.nio.file.Files
import java.nio.file.Path

class DirectWorkDirStorageTest extends Specification {

    def 'prepare should attach the S3 client to the provider, for every area'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def provider = (FovusFileSystemProvider) fs.provider()
        def files = provider.newFileSystem(URI.create('fovus:///fovus-storage/files'), [:])
        def client = Stub(FovusS3Client) {
            head('pipelines/p-1-user/x') >> new S3Entry('pipelines/p-1-user/x', 3L, null, false)
            head('files/data/in.txt') >> new S3Entry('files/data/in.txt', 5L, null, false)
        }
        def connector = Mock(S3Connector)
        def storage = new DirectWorkDirStorage((FovusPath) fs.getPath('/fovus-storage/pipelines'), connector, Stub(LibraryLister))

        when:
        storage.prepare('p-1-user')

        then: 'the work directory and a files/ input, on another file system of the same provider, both read through it'
        1 * connector.connect('p-1-user') >> client
        provider.hasS3Client()
        Files.size(fs.getPath('/fovus-storage/pipelines/p-1-user/x')) == 3
        Files.size(files.getPath('/fovus-storage/files/data/in.txt')) == 5
    }

    def 'prepare should attach the Library listing, so a Library file is found without a mount'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def provider = (FovusFileSystemProvider) fs.provider()
        def library = provider.newFileSystem(URI.create('fovus:///fovus-storage/library'), [:])
        def connector = Stub(S3Connector) { connect('p-1-user') >> Stub(FovusS3Client) }
        def lister = Mock(LibraryLister)

        when:
        new DirectWorkDirStorage((FovusPath) fs.getPath('/fovus-storage/pipelines'), connector, lister).prepare('p-1-user')
        def size = Files.size(library.getPath('/fovus-storage/library/shared/ref.fa'))

        then:
        1 * lister.list('/fovus-storage/library/shared/') >>
                '[{"name": "ref.fa", "relativePath": "ref.fa", "type": "file", "size": 4, "lastModified": "2026-12-01T10:00:00Z"}]'
        size == 4
    }

    def 'a second prepare should keep the attached client and not fetch credentials again'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def connector = Mock(S3Connector)
        def root = (FovusPath) fs.getPath('/fovus-storage/pipelines')

        when: 'the trace observer prepares at flow creation, then the executor when it registers'
        new DirectWorkDirStorage(root, connector, Stub(LibraryLister)).prepare('p-1-user')
        new DirectWorkDirStorage(root, connector, Stub(LibraryLister)).prepare('p-1-user')

        then:
        1 * connector.connect('p-1-user') >> Stub(FovusS3Client)
        fs.provider().hasS3Client()
    }

    def 'prepare should check read and write access at start-up'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def client = Mock(FovusS3Client)
        def connector = Stub(S3Connector) { connect('p-1-user') >> client }

        when:
        new DirectWorkDirStorage((FovusPath) fs.getPath('/fovus-storage/pipelines'), connector, Stub(LibraryLister)).prepare('p-1-user')

        then: 'one listing with the read token, then the work folder marker with the write token'
        1 * client.hasChildren('pipelines/p-1-user/')

        then:
        1 * client.putDirectoryMarker('pipelines/p-1-user/fovus-work/')
        0 * client._
        fs.provider().hasS3Client()
    }

    def 'a failed start-up check should stop the run with its message and attach nothing'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def client = Stub(FovusS3Client) {
            putDirectoryMarker(_) >> { throw new AccessDeniedException('fovus:///fovus-storage/pipelines/p-1-user/fovus-work/', null,
                                                                      "Fovus storage credentials don't allow write on pipelines/p-1-user/fovus-work/ (write token)") }
        }
        def connector = Stub(S3Connector) { connect('p-1-user') >> client }

        when:
        new DirectWorkDirStorage((FovusPath) fs.getPath('/fovus-storage/pipelines'), connector, Stub(LibraryLister)).prepare('p-1-user')

        then:
        def e = thrown(AbortOperationException)
        e.message.startsWith('[FOVUS] ')
        e.message.contains("Fovus storage credentials don't allow write on pipelines/p-1-user/fovus-work/ (write token)")
        !fs.provider().hasS3Client()
    }

    def 'a credentials failure should stop the run with its message'() {
        given:
        def connector = Stub(S3Connector) {
            connect(_) >> { throw new StorageCredentialsException(FovusStorageCredentialsSource.NOT_SIGNED_IN, false) }
        }
        def root = (FovusPath) StorageTestSupport.fileSystem().getPath('/fovus-storage/pipelines')

        when:
        new DirectWorkDirStorage(root, connector, Stub(LibraryLister)).prepare('p-1-user')

        then:
        def e = thrown(AbortOperationException)
        e.message == "[FOVUS] ${FovusStorageCredentialsSource.NOT_SIGNED_IN}".toString()
    }

    def 'Fovus paths are local to direct mode and are already compute-node paths'() {
        given:
        def fs = StorageTestSupport.fileSystem()
        def storage = new DirectWorkDirStorage((FovusPath) fs.getPath('/fovus-storage/pipelines'), Stub(S3Connector), Stub(LibraryLister))

        expect:
        storage.isForeignFile(Path.of('/home/me/input.txt'))
        !storage.isForeignFile(fs.getPath('/fovus-storage/files/input.txt'))
        storage.remotePath(fs.getPath('/fovus-storage/pipelines/p-1-user/fovus-work/ab/cdef/.command.run')) ==
                Path.of('/fovus-storage/pipelines/p-1-user/fovus-work/ab/cdef/.command.run')
    }
}
