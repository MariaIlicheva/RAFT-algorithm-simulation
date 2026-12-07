package ru.university.raft.storage;

import ru.university.raft.node.LogRec;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

// Хранилище в памяти, которое имитирует диск
public class MemoryStorage implements Storage {
	private volatile long currentTerm = 0;
	private volatile int votedFor = -1;

	// CopyOnWriteArrayList: узел пишет из своего потока, а тесты читают из другого
	private final List<LogRec> log = new CopyOnWriteArrayList<>();

	@Override
	public long getCurrentTerm() {
		return currentTerm;
	}

	@Override
	public int getVotedFor() {
		return votedFor;
	}

	@Override
	public synchronized void saveTermAndVote(long term, int votedFor) {
		this.currentTerm = term;
		this.votedFor = votedFor;
	}

	@Override
	public List<LogRec> log() {
		return log;
	}
}
