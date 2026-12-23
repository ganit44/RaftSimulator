package com.practice.raft.logs;

public record LogEntry(long term, byte[] data) {
    public LogEntry(long term, String data) {
        this(term, data.getBytes());
    }

    public LogEntry(long term) {
        this(term, new byte[0]);
    }

    public long term() {
        return term;
    }

    public byte[] data() {
        return data;
    }
}
