package ru.university.raft.message;

// senderId здесь — это id голосующего узла (того, кто отвечает на RequestVote).
public record RequestVoteResponse(long term, int senderId, boolean voteGranted) implements Message {
}
