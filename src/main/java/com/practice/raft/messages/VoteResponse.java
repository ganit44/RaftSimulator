package com.practice.raft.messages;

/**
 * VoteResponse
 */
public record VoteResponse(
    int fromNodeId,
    int toNodeId,
    long currentTerm,
    boolean leaderAccepted
) implements Message {
    public int fromNodeId() {
        return fromNodeId;
    }

    public int toNodeId() {
        return toNodeId;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public boolean leaderAccepted() {
        return leaderAccepted;
    }
}
