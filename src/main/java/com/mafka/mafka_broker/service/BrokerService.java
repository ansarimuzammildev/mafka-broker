package com.mafka.mafka_broker.service;

import java.io.IOException;
import java.util.List;

import org.springframework.stereotype.Service;

@Service
public class BrokerService {

    private final StorageService storageService;
    private final PartitionService partitionService;

    public BrokerService(StorageService storageService, PartitionService partitionService) {
        this.storageService = storageService;
        this.partitionService = partitionService;
    }

    public long produce(String topic, String key, String value) throws IOException {

        int partition = partitionService.resolvePartition(topic, key);
        return storageService.appendMessage(topic, partition, key, value);
    }

    public List<String> consume(String topic, int partition, long offset)
            throws IOException {

        return storageService.readMessages(topic, partition, offset);
    }
}