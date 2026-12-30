package com.practice.raft.messages;

/**
 * VoteResponse
 */
public record VoteResponse(
    int fromNodeId,
    int toNodeId,
    long currentTerm,
    boolean leaderAccepted
) implements Message {}
