package com.practice.raft.messages;

public record LogResponse(
    int fromFollowerId,
    int leaderNodeId,
    long currentTerm,
    int ackTillLength,
    boolean logRequestAccepted
) implements Message {}
