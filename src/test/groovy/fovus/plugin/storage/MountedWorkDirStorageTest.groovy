package fovus.plugin.storage

import fovus.plugin.nio.FovusFileSystemProvider
import fovus.plugin.nio.LibraryLister
import fovus.plugin.nio.StorageTestSupport
import fovus.plugin.util.FovusPathFactory
import nextflow.file.FileHelper
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Files
import java.nio.file.Path

class MountedWorkDirStorageTest extends Specification {

    @TempDir
    Path tempDir

    FovusFileSystemProvider provider = new FovusFileSystemProvider()
    LibraryLister lister = { String folder -> '[{"name": "ref.fa", "relativePath": "ref.fa", "type": "file", "size": 4, "lastModified": "2026-11-30T08:15:00Z"}]' } as LibraryLister

    def setup() {
        FileHelper.providersMap['fovus'] = provider
        provider.libraryMounted = false
    }

    def cleanup() {
        FileHelper.providersMap.remove('fovus')
    }

    def 'prepare should mount the parent of the work directory'() {
        given:
        def client = Mock(FovusStorageClient)
        def storage = new MountedWorkDirStorage(client, tempDir.resolve('mnt/pipelines'), lister)

        when:
        storage.prepare('p-1-user')

        then:
        1 * client.validateOrMountFovusStorage(tempDir.resolve('mnt'))
    }

    def 'outside Fovus, prepare should attach the Library listing, so a fovus:// Library input is found without S3 or the mount'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), lister)

        when:
        storage.prepare('p-1-user')

        then:
        Files.size(FovusPathFactory.create('fovus:///fovus-storage/library/shared/ref.fa')) == 4
    }

    def 'on the pipeline host, prepare should attach no Library listing'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), null)

        when:
        storage.prepare('p-1-user')
        Files.size(FovusPathFactory.create('fovus:///fovus-storage/library/shared/ref.fa'))

        then:
        def e = thrown(IllegalStateException)
        e.message == FovusFileSystemProvider.LIBRARY_NOT_ATTACHED_MESSAGE
    }

    def 'paths should be rewritten to /fovus-storage as today'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), lister)

        expect:
        storage.remotePath(tempDir.resolve('mnt/pipelines/p-1/fovus-work/ab/cdef/.command.run')) ==
                Path.of('/fovus-storage/pipelines/p-1/fovus-work/ab/cdef/.command.run')
    }

    def 'files outside the mount or on another file system should be foreign'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), lister)

        expect:
        !storage.isForeignFile(tempDir.resolve('mnt/files/input.txt'))
        storage.isForeignFile(tempDir.resolve('elsewhere/input.txt'))
        storage.isForeignFile(StorageTestSupport.fileSystem().getPath('/fovus-storage/files/input.txt'))
    }

    def 'outside Fovus, a Library input should not be staged, and tasks should read it at /fovus-storage/library/: #input'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), lister)
        def path = input.startsWith('fovus:') ? FovusPathFactory.create(input) : Path.of(input.replace('<mnt>', tempDir.resolve('mnt').toString()))

        expect:
        !storage.isForeignFile(path)
        storage.remotePath(path) == Path.of('/fovus-storage/library/shared/ref.fa')

        where:
        input << ['fovus:///fovus-storage/library/shared/ref.fa', '/fovus-storage/library/shared/ref.fa', '<mnt>/library/shared/ref.fa']
    }

    def 'outside Fovus, a path that climbs out of the Library should not be read as a Library input'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), lister)

        expect:
        storage.isForeignFile(FovusPathFactory.create('fovus:///fovus-storage/library/../files/x'))
        storage.isForeignFile(Path.of('/fovus-storage/library/../secret.txt'))
    }

    def 'on the pipeline host, Library inputs should be handled as before'() {
        given:
        def storage = new MountedWorkDirStorage(Mock(FovusStorageClient), tempDir.resolve('mnt/pipelines'), null)

        expect:
        storage.isForeignFile(FovusPathFactory.create('fovus:///fovus-storage/library/shared/ref.fa'))
        storage.isForeignFile(Path.of('/fovus-storage/library/shared/ref.fa'))
        !storage.isForeignFile(tempDir.resolve('mnt/library/shared/ref.fa'))
        storage.remotePath(tempDir.resolve('mnt/library/shared/ref.fa')) == Path.of('/fovus-storage/library/shared/ref.fa')
    }
}
