package com.mafka.mafka_broker.modal;

public class Message {

    private long offset;
    private long timestamp;
    private String key;
    private String value;

    public Message(long offset, long timestamp, String key, String value) {
        this.offset = offset;
        this.timestamp = timestamp;
        this.key = key;
        this.value = value;
    }

    public long getOffset() {
        return offset;
    }

    public long getTimestamp() {

        return timestamp;
    }

    public String getKey() {
        return key;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return "Message [offset=" + offset + ", timestamp=" + timestamp + ", key=" + key + ", value=" + value + "]";
    }

}