package com.mafka.mafka_broker.modal;

public class ProducerRequest {
    private String topic;
    private String key;
    private String value;

    public ProducerRequest(String topic, String key, String value) {
        this.topic = topic;
        this.key = key;
        this.value = value;
    }

    public String getTopic() {
        return topic;
    }

    public String getKey() {
        return key;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return "ProducerRequest [topic=" + topic + ", key=" + key + ", value=" + value + "]";
    }
}
