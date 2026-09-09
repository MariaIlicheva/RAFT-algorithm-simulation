package ru.university.raft.message;

import ru.university.raft.node.LogEntry;

import java.util.List;

// senderId здесь — это leaderId. Пустой entries используется как heartbeat.
public record AppendEntries(long term, int senderId, int prevLogIndex, long prevLogTerm,
                             List<LogEntry> entries, int leaderCommit) implements Message {
}
