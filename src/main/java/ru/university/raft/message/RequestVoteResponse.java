package ru.university.raft.message;

public record RequestVoteResponse(long term, int senderId, boolean voteGranted) implements Message {
	
}
