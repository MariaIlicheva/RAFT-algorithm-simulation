package ru.university.raft.message;

// Общий интерфейс всех RPC-сообщений Raft. sealed позволяет обрабатывать
// все варианты в switch без default и не забыть добавить обработку нового типа.
public sealed interface Message permits RequestVote, RequestVoteResponse, AppendEntries, AppendEntriesResponse {
    long term();
    int senderId();
}
