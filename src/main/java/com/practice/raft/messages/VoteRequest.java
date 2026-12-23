package com.practice.raft.messages;

public record VoteRequest(
    int fromNodeId,
    long currentTerm,
    long logLenth,
    long lastTerm
) implements Message {
    public int fromNodeId() {
        return fromNodeId;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public long logLenth() {
        return logLenth;
    }

    public long lastTerm() {
        return lastTerm;
    }
}
