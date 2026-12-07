package ru.university.raft.node;

// Одна запись в журнале Raft: команда и term, в котором она была добавлена.

public record LogRec(long term, String command) {

	// пустая запись, которую лидер добавляет сразу после избрания (раздел 8 статьи):
	// без неё лидер не может закоммитить записи прошлых термов, пока не придёт новая команда
	public static final String NO_OP = "__NO_OP__";

	public boolean isNoOp() {
		return NO_OP.equals(command);
	}
}
