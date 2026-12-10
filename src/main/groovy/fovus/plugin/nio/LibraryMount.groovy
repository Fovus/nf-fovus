package fovus.plugin.nio

import groovy.transform.CompileStatic

import java.nio.file.Files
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

    Path localPathOf(FovusPath path) {
        return root.resolve(path.getKey())
    }

    void checkMounted() throws IOException {
        if (!Files.isDirectory(root)) {
            throw new IOException("${root} is not a folder on this machine: Fovus library/ paths are read through the Fovus storage mount, so run `fovus storage mount` before Nextflow".toString())
        }
    }
}
