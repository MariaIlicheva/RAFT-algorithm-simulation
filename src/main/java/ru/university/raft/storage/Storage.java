package ru.university.raft.storage;

import ru.university.raft.node.LogRec;

import java.util.List;

// Персистентное состояние узла Raft
// Эти данные должны переживать падение узла.
// commitIndex, lastApplied, nextIndex/matchIndex, машина состояний теряются при падении и восстанавливается заново
public interface Storage {
	long getCurrentTerm();
	int getVotedFor();

	// терм и голос сохраняются вместе, чтобы не было момента,
	// когда сохранён новый терм, а голос остался от старого
	void saveTermAndVote(long term, int votedFor);

	// журнал; узел меняет его напрямую, поэтому все изменения сохранены
	List<LogRec> log();
}
