package com.mafka.mafka_broker.service;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.List;

import org.springframework.stereotype.Service;

@Service
public class StorageService {
    private static final String BASE_DIR = "mafka_data";

    public synchronized long appendMessage(
            String topic,
            int partition,
            String key,
            String value) throws IOException {

        File dir = new File(BASE_DIR + "/" + topic);
        dir.mkdirs();

        File file = new File(dir, "partition-" + partition + ".log");
        file.createNewFile();

        long offset = file.length();

        String record = offset + "|" + System.currentTimeMillis() + "|" + key + "|" + value + "\n";

        // Write the 'record' String as bytes because Files.write works with byte arrays
        // for low-level, efficient file I/O.
        // It's also encoding-agnostic, so you can control the file format (e.g.,
        // UTF-8).
        // Using .getBytes() converts the text to a byte array compatible with
        // Files.write.
        Files.write(file.toPath(), record.getBytes(), StandardOpenOption.APPEND);

        return offset;
    }

    public List<String> readMessages(String topic, int partition, long offset) throws IOException {
        File file = new File(BASE_DIR + "/" + topic +
                "/partition-" + partition + ".log");

        if (!file.exists())
            return List.of();

        return Files.readAllLines(file.toPath())
                .stream()
                .filter(line -> {
                    long msgOffset = Long.parseLong(line.split("\\|")[0]);
                    return msgOffset >= offset;
                })
                .toList();
    }

}
