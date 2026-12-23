package com.practice.raft.messages;

public record LogResponse(
    int fromFollowerId,
    int leaderNodeId,
    long currentTerm,
    int ack,
    boolean logRequestAccepted
) implements Message {
    public int fromFollowerId() {
        return fromFollowerId;
    }

    public int leaderNodeId() {
        return leaderNodeId;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public int ack() {
        return ack;
    }

    public boolean logRequestAccepted() {
        return logRequestAccepted;
    }
}
