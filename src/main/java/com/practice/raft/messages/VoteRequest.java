package com.practice.raft.messages;

public record VoteRequest(
    int fromNodeId,
    long currentTerm,
    long logLenth,
    long lastTerm
) implements Message {}
