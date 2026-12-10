package fovus.plugin.nio

import groovy.transform.CompileStatic

import java.nio.file.DirectoryStream
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.Paths

/**
 * The Library is read in place through the Fovus storage mount, never through the direct-mode S3 client: that
 * client holds credentials for the workspace bucket only, and the Library lives in a bucket of its own.
 */
@CompileStatic
class LibraryMount {

    /** Where the mount shows the Library on the machine running Nextflow; a test points it at a temporary folder. */
    Path root = Paths.get('/fovus-storage/library')

    Path localPathOf(FovusPath path) throws IOException {
        final Path local = root.resolve(path.getKey()).normalize()
        // A key such as library/../x must not reach a local file outside the Library
        if (!local.startsWith(root.normalize())) throw new NoSuchFileException(path.toString())
        return local
    }

    DirectoryStream<Path> newDirectoryStream(FovusPath dir, DirectoryStream.Filter<? super Path> filter) throws IOException {
        checkMounted()
        final List<Path> children = []
        Files.newDirectoryStream(localPathOf(dir)).withCloseable { DirectoryStream<Path> entries ->
            for (Path entry : entries) {
                final Path child = dir.resolve(entry.fileName.toString())
                if (filter == null || filter.accept(child)) children.add(child)
            }
        }
        return new DirectoryStream<Path>() {
            @Override
            Iterator<Path> iterator() {
                return children.iterator()
            }

            @Override
            void close() {
            }
        }
    }

    void checkMounted() throws IOException {
        if (!Files.isDirectory(root)) {
            throw new IOException("${root} is not a folder on this machine: Fovus library/ paths are read through the Fovus storage mount, so run `fovus storage mount` before Nextflow".toString())
        }
    }
}
