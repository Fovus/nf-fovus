package fovus.plugin.nio

import groovy.json.JsonException
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic

import java.nio.file.DirectoryStream
import java.nio.file.NoSuchFileException
import java.nio.file.NotDirectoryException
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.concurrent.ConcurrentHashMap

/**
 * The Library on a machine outside Fovus, such as the user's own: no file content is read here. Whether a path
 * exists, its size and its date come from the Fovus storage listing, and tasks read the files at
 * {@code /fovus-storage/library/} on the compute node.
 */
@CompileStatic
class LibraryListing {

    static final String LIBRARY_ROOT = '/fovus-storage/library/'

    private final LibraryLister lister

    /** One listing per folder for the run: Nextflow reads a file's attributes several times, and each listing starts the CLI. */
    private final Map<String, Map<String, FovusFileAttributes>> folders = new ConcurrentHashMap<>()

    LibraryListing(LibraryLister lister) {
        this.lister = lister
    }

    FovusFileAttributes readAttributes(FovusPath path) throws IOException {
        final String key = keyOf(path)
        final int slash = key.lastIndexOf('/')
        final FovusFileAttributes attributes = childrenOf(slash < 0 ? '' : key.substring(0, slash)).get(key.substring(slash + 1))
        if (attributes == null) throw new NoSuchFileException(path.toString())
        return attributes
    }

    DirectoryStream<Path> newDirectoryStream(FovusPath dir, DirectoryStream.Filter<? super Path> filter) throws IOException {
        final String key = dir.isAreaRoot() ? '' : keyOf(dir)
        final Map<String, FovusFileAttributes> entries = childrenOf(key)
        // Fovus storage has no empty folders: an empty listing is a missing folder or a file
        if (entries.isEmpty() && !dir.isAreaRoot() && readAttributes(dir).isRegularFile()) {
            throw new NotDirectoryException(dir.toString())
        }
        final List<Path> children = []
        for (String name : entries.keySet().sort()) {
            final Path child = dir.resolve(name)
            if (filter == null || filter.accept(child)) children.add(child)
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

    private static String keyOf(FovusPath path) throws NoSuchFileException {
        final String key = path.getKey()
        // A key such as library/../x must not reach a listing outside the Library
        if (key.split('/').any { String part -> part == '.' || part == '..' }) throw new NoSuchFileException(path.toString())
        return key
    }

    private Map<String, FovusFileAttributes> childrenOf(String folderKey) throws IOException {
        final Map<String, FovusFileAttributes> cached = folders.get(folderKey)
        if (cached != null) return cached
        final String folder = LIBRARY_ROOT + (folderKey.isEmpty() ? '' : folderKey + '/')
        final Map<String, FovusFileAttributes> listed = parse(folder, folderKey, lister.list(folder))
        final Map<String, FovusFileAttributes> raced = folders.putIfAbsent(folderKey, listed)
        return raced != null ? raced : listed
    }

    private static Map<String, FovusFileAttributes> parse(String folder, String folderKey, String output) throws IOException {
        final Object entries
        try {
            entries = new JsonSlurper().parseText(jsonOf(output))
        }
        catch (JsonException | IllegalArgumentException e) {
            throw unreadable(folder, e)
        }
        if (!(entries instanceof List)) throw unreadable(folder, null)
        final String prefix = FovusPath.LIBRARY + '/' + (folderKey.isEmpty() ? '' : folderKey + '/')
        final Map<String, FovusFileAttributes> children = [:]
        for (Object item : (List) entries) {
            if (!(item instanceof Map) || !(((Map) item).get('name') instanceof String)) throw unreadable(folder, null)
            final Map entry = (Map) item
            final boolean isFolder = entry.get('type') == 'folder'
            final String name = ((String) entry.get('name')).replaceAll('/+$', '')
            if (name.isEmpty()) continue
            // Like the CLI, an exact file takes precedence over a folder of the same name
            if (isFolder && children.containsKey(name)) continue
            children.put(name, isFolder
                    ? new FovusFileAttributes(prefix + name + '/', null, 0, true, false)
                    : new FovusFileAttributes(prefix + name, timeOf(folder, entry.get('lastModified')), sizeOf(entry.get('size')), false, true))
        }
        return children
    }

    /** Skips anything the CLI prints before the array, such as a notice. */
    private static String jsonOf(String output) {
        final int start = output.startsWith('[') ? 0 : output.indexOf('\n[')
        return start < 0 ? output : output.substring(start)
    }

    private static long sizeOf(Object size) {
        return size instanceof Number ? ((Number) size).longValue() : 0L
    }

    private static FileTime timeOf(String folder, Object lastModified) throws IOException {
        if (lastModified == null) return null
        try {
            return FileTime.from(Instant.parse(lastModified.toString()))
        }
        catch (DateTimeParseException e) {
            throw unreadable(folder, e)
        }
    }

    private static IOException unreadable(String folder, Exception cause) {
        return new IOException("Unable to read the Fovus CLI's listing of ${folder}".toString(), cause)
    }
}
