package ru.university.raft.message;
import ru.university.raft.node.LogRec;

import java.util.List;

public record AppendEntries(long term, int senderId, int prevLogIndex, long prevLogTerm, List<LogRec> entries, int leaderCommit) implements Message {

}

