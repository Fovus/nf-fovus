package fovus.plugin.nio

import groovy.transform.CompileStatic

/** Lists one Library folder through the Fovus storage list API. */
@CompileStatic
interface LibraryLister {

    /**
     * @param folder a folder such as {@code /fovus-storage/library/shared/}, with its trailing slash
     * @return the folder's direct children as the JSON array {@code fovus storage list} prints
     */
    String list(String folder) throws IOException
}
