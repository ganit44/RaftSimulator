package com.practice.raft.messages;

import com.practice.raft.logs.LogEntry;
import java.util.List;

public record LogRequest(
    int leaderNodeId,
    long currentTerm,
    int prefixLength,
    long prefixTerm,
    int commitLength,
    List<LogEntry> suffix
) implements Message {}
