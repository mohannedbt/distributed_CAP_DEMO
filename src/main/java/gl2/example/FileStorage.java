package gl2.example;

import java.nio.file.*;
import java.util.*;

public class FileStorage {

    private final Path path;

    public FileStorage(int replicaId) {
        this.path = Paths.get("replica" + replicaId + ".txt");
    }

    public synchronized void appendLine(String line) throws Exception {

        Files.write(
                path,
                (line + "\n").getBytes(),
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    public synchronized String getLastLine() throws Exception {

        if(!Files.exists(path))
            return "EMPTY";

        List<String> lines = Files.readAllLines(path);

        if(lines.isEmpty())
            return "EMPTY";

        return lines.get(lines.size()-1);
    }

    public synchronized List<String> getAllLines() throws Exception {

        if(!Files.exists(path))
            return new ArrayList<>();

        return Files.readAllLines(path);
    }
}