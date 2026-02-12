package com.mafka.mafka_broker.shell;

import java.util.ArrayList;
import java.util.List;

import org.springframework.shell.standard.ShellComponent;
import org.springframework.shell.standard.ShellMethod;
import org.springframework.shell.standard.ShellOption;

import com.mafka.mafka_broker.service.BrokerService;
import com.mafka.mafka_broker.service.TopicService;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@ShellComponent
public class ThroughputCommands {

    private final BrokerService brokerService;
    private final TopicService topicService;

    public ThroughputCommands(BrokerService brokerService, TopicService topicService) {
        this.brokerService = brokerService;
        this.topicService = topicService;
    }

    @ShellMethod(value = "Run throughput test (writes then reads). Use --runs N for min/avg/max.", key = "throughput")
    public String throughput(
            @ShellOption(defaultValue = "1000") int writes,
            @ShellOption(defaultValue = "3") int partitions,
            @ShellOption(defaultValue = "1") int runs) throws Exception {

        List<Double> writesPerSecList = new ArrayList<>();
        List<Double> readsPerSecList = new ArrayList<>();

        for (int run = 0; run < runs; run++) {
            String topic = runs == 1 ? "throughput-test" : "throughput-test-run-" + run;
            topicService.createTopic(topic, partitions);

            long t0 = System.nanoTime();
            for (int i = 0; i < writes; i++) {
                brokerService.produce(topic, "k" + i, "v" + i);
            }
            long t1 = System.nanoTime();
            int readCount = 0;
            for (int p = 0; p < partitions; p++) {
                readCount += brokerService.consume(topic, p, 0).size();
            }
            long t2 = System.nanoTime();

            double writeMs = (t1 - t0) / 1_000_000.0;
            double readMs = (t2 - t1) / 1_000_000.0;
            writesPerSecList.add(writeMs > 0 ? writes * 1000.0 / writeMs : 0);
            readsPerSecList.add(readMs > 0 ? readCount * 1000.0 / readMs : 0);
        }

        if (runs == 1) {
            return String.format("Writes: %d in 1 run (%.1f/s) | Reads (%.1f/s)",
                    writes, writesPerSecList.get(0), readsPerSecList.get(0));
        }

        double writeMin = writesPerSecList.stream().min(Double::compareTo).orElse(0.0);
        double writeAvg = writesPerSecList.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        double writeMax = writesPerSecList.stream().max(Double::compareTo).orElse(0.0);
        double readMin = readsPerSecList.stream().min(Double::compareTo).orElse(0.0);
        double readAvg = readsPerSecList.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        double readMax = readsPerSecList.stream().max(Double::compareTo).orElse(0.0);

        return String.format(
                "Runs: %d | Writes/sec: min=%.1f avg=%.1f max=%.1f | Reads/sec: min=%.1f avg=%.1f max=%.1f",
                runs, writeMin, writeAvg, writeMax, readMin, readAvg, readMax);
    }

    @ShellMethod(value = "Run write and read at the same time for a fixed duration (seconds)", key = "throughput-concurrent")
    public String throughputConcurrent(
            @ShellOption(defaultValue = "10") int durationSec,
            @ShellOption(defaultValue = "3") int partitions) throws Exception {

        String topic = "throughput-concurrent-test";
        topicService.createTopic(topic, partitions);

        AtomicLong writesDone = new AtomicLong(0);
        AtomicLong messagesRead = new AtomicLong(0);
        long deadlineMs = System.currentTimeMillis() + durationSec * 1000L;

        Runnable producer = () -> {
            try {
                long i = 0;
                while (System.currentTimeMillis() < deadlineMs) {
                    brokerService.produce(topic, "k" + i, "v" + i);
                    i++;
                    writesDone.set(i);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        Runnable consumer = () -> {
            try {
                while (System.currentTimeMillis() < deadlineMs) {
                    for (int p = 0; p < partitions; p++) {
                        messagesRead.addAndGet(brokerService.consume(topic, p, 0).size());
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        ExecutorService exec = Executors.newFixedThreadPool(2);
        exec.submit(producer);
        exec.submit(consumer);
        exec.shutdown();
        exec.awaitTermination(durationSec + 5, TimeUnit.SECONDS);

        long totalWrites = writesDone.get();
        long totalReads = messagesRead.get();
        double writesPerSec = durationSec > 0 ? totalWrites / (double) durationSec : 0;
        double readsPerSec = durationSec > 0 ? totalReads / (double) durationSec : 0;

        return String.format("Concurrent %d s | Writes: %d (%.1f/s) | Read ops: %d msgs (%.1f/s)",
                durationSec, totalWrites, writesPerSec, totalReads, readsPerSec);
    }
}