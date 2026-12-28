package com.practice.raft.messages;

public record LogResponse(
    int fromFollowerId,
    int leaderNodeId,
    long currentTerm,
    int ackTillLength,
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

    public int ackTillLength() {
        return ackTillLength;
    }

    public boolean logRequestAccepted() {
        return logRequestAccepted;
    }
}
