package ru.university.raft.message;

// senderId здесь — это candidateId: узел, который просит проголосовать за него.
public record RequestVote(long term, int senderId, int lastLogIndex, long lastLogTerm) implements Message {
}
