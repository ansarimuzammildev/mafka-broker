package com.mafka.mafka_broker.service;

import org.springframework.stereotype.Service;

@Service
public class PartitionService {

    private final TopicService topicService;

    public PartitionService(TopicService topicService) {
        this.topicService = topicService;
    }

    public int resolvePartition(String topic, String key) {
        int partitions = topicService.getPartitionCount(topic);
        if (partitions == 0) {
            throw new RuntimeException("Topic not found");
        }

        return Math.abs(key.hashCode()) % partitions;
    }
}
