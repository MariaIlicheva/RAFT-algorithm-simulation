package ru.university.raft.message;

public record RequestVote(long term, int senderId, int lastLogIndex, long lastLogTerm) implements Message {
}
