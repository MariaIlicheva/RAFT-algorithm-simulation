package ru.university.raft.node;

// Узел не может принять команду, потому что он не лидер
// leaderHint - id узла, которого он считает лидером, или -1, если не знает
public class NotLeaderException extends RuntimeException {
	private static final long serialVersionUID = 1L;

	private final int leaderHint;

	public NotLeaderException(int leaderHint) {
		super(leaderHint == -1 ? "узел не лидер, лидер неизвестен" : "узел не лидер, лидер: " + leaderHint);
		this.leaderHint = leaderHint;
	}

	public int getLeaderHint() {
		return leaderHint;
	}
}
