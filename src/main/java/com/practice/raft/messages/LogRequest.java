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
) implements Message {
    public int leaderNodeId() {
        return leaderNodeId;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public int prefixLength() {
        return prefixLength;
    }

    public long prefixTerm() {
        return prefixTerm;
    }

    public int commitLength() {
        return commitLength;
    }

    public List<LogEntry> suffix() {
        return suffix;
    }
}
