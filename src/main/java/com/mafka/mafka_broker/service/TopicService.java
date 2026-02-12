package com.mafka.mafka_broker.service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

@Service
public class TopicService {
    private Map<String, Integer> topicPartitions = new ConcurrentHashMap<>();

    public void createTopic(String topic, int partitions) {
        topicPartitions.put(topic, partitions);
    }

    public int getPartitionCount(String topic) {
        return topicPartitions.getOrDefault(topic, 0);
    }

    public boolean exists(String topic) {
        return topicPartitions.containsKey(topic);
    }
}