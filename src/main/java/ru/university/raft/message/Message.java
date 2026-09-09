package ru.university.raft.message;

public sealed interface Message permits RequestVote, RequestVoteResponse, AppendEntries, AppendEntriesResponse {
    long term();
    int senderId();
}
