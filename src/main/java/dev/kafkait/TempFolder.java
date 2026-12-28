package dev.kafkait;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** A new folder that is deleted when closed. It is on the real disk, because /tmp is often only memory. */
record TempFolder(Path path) implements AutoCloseable {

    TempFolder(String prefix) throws IOException {
        this(Files.createTempDirectory(Path.of("").toAbsolutePath(), prefix));
    }

    @Override
    public void close() throws IOException {
        List<Path> files;
        try (Stream<Path> paths = Files.walk(path)) {
            files = paths.sorted(Comparator.reverseOrder()).toList();       // files before their folder
        }
        for (Path file : files) Files.delete(file);
    }
}
