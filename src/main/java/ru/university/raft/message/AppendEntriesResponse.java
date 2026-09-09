package ru.university.raft.message;

public record AppendEntriesResponse(long term, int senderId, boolean success, int matchIndex) implements Message {
}
