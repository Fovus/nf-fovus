package fovus.plugin.storage

import fovus.plugin.nio.FovusFileSystemProvider
import fovus.plugin.nio.FovusPath
import fovus.plugin.nio.LibraryLister
import groovy.transform.CompileStatic

import java.nio.file.FileSystems
import java.nio.file.Path

/**
 * Mount mode: Fovus storage is FUSE-mounted at the parent of {@code workDir}. On a machine outside Fovus that mount
 * has no Library: a Library input is listed through Fovus, never staged, and tasks read it at
 * {@code /fovus-storage/library/} on the compute node.
 */
@CompileStatic
class MountedWorkDirStorage implements WorkDirStorage {

    private static final String REMOTE_MOUNT_POINT = '/fovus-storage'
    private static final Path REMOTE_LIBRARY = Path.of(REMOTE_MOUNT_POINT, FovusPath.LIBRARY)

    private final FovusStorageClient storageClient
    private final Path mountDir
    private final LibraryLister libraryLister

    /**
     * @param libraryLister lists the Library outside Fovus; {@code null} on the Fovus pipeline host, where the Library
     *                      is mounted and its inputs are handled as before
     */
    MountedWorkDirStorage(FovusStorageClient storageClient, Path sessionWorkDir, LibraryLister libraryLister) {
        this.storageClient = storageClient
        this.mountDir = sessionWorkDir.parent
        this.libraryLister = libraryLister
    }

    @Override
    void prepare(String pipelineId) {
        storageClient.validateOrMountFovusStorage(mountDir)
        if (libraryLister != null) FovusFileSystemProvider.installed().attachLibraryLister(libraryLister)
    }

    @Override
    boolean isForeignFile(Path path) {
        if (libraryPathOf(path) != null) return false
        if (path.fileSystem != FileSystems.default) return true
        return !path.toAbsolutePath().startsWith(mountDir.toAbsolutePath())
    }

    @Override
    Path remotePath(Path file) {
        final Path library = libraryPathOf(file)
        if (library != null) return library
        // Replace the mount point part with the REMOTE_MOUNT_POINT
        return Path.of(REMOTE_MOUNT_POINT, file.toString().replace(mountDir.toString(), ''))
    }

    /**
     * Off the pipeline host, the compute-node path of a Library input: a {@code fovus://} Library path, or a local
     * path under {@code /fovus-storage/library} or the mount's {@code library} folder, which this machine does not have.
     */
    private Path libraryPathOf(Path path) {
        if (libraryLister == null) return null
        if (path instanceof FovusPath && FovusPath.LIBRARY != ((FovusPath) path).fileType) return null
        if (!(path instanceof FovusPath) && path.fileSystem != FileSystems.default) return null
        final Path absolute = Path.of(path.toAbsolutePath().toString()).normalize()
        if (absolute.startsWith(REMOTE_LIBRARY)) return absolute
        if (path instanceof FovusPath) return null
        final Path mountedLibrary = mountDir.toAbsolutePath().normalize().resolve(FovusPath.LIBRARY)
        return absolute.startsWith(mountedLibrary) ? REMOTE_LIBRARY.resolve(mountedLibrary.relativize(absolute)) : null
    }
}
