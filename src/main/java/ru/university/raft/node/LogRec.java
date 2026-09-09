package ru.university.raft.node;

// Одна запись в журнале Raft: команда и term, в котором она была добавлена.

public record LogRec(long term, String command) {

}