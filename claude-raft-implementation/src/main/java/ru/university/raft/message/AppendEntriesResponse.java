package ru.university.raft.message;

// senderId здесь — это id узла-фоловера, который отвечает лидеру.
public record AppendEntriesResponse(long term, int senderId, boolean success, int matchIndex) implements Message {
}
