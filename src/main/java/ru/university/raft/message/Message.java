package ru.university.raft.message;

public sealed interface Message permits RequestVote, RequestVoteResponse, AppendEntries, AppendEntriesResponse, ClientRequest {
    long term();
    int senderId();
}
