package ru.university.raft;

import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.RaftNode;

import java.util.List;
import java.util.function.BooleanSupplier;

// общие вспомогательные методы для тестов
final class RaftTestUtils {

	private RaftTestUtils() {
	}

	// ждём, пока условие станет истинным; false, если не дождались
	static boolean awaitTrue(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			if (condition.getAsBoolean()) {
				return true;
			}
			Thread.sleep(20);
		}
		return condition.getAsBoolean();
	}

	static RaftNode awaitLeader(Cluster cluster, long timeoutMs) throws InterruptedException {
		awaitTrue(() -> cluster.getLeader() != null, timeoutMs);
		return cluster.getLeader();
	}

	// все живые узлы применили одинаковые команды в одинаковом порядке, и их не меньше minCount
	static boolean allAliveNodesApplied(Cluster cluster, int minCount) {
		List<String> reference = null;
		for (RaftNode node : cluster.getNodes()) {
			if (cluster.isCrashed(node.getId())) {
				continue;
			}
			List<String> applied = node.getAppliedCommands();
			if (applied.size() < minCount) {
				return false;
			}
			if (reference == null) {
				reference = applied;
			} else if (!reference.equals(applied)) {
				return false;
			}
		}
		return true;
	}

	// State Machine Safety: у любых двух узлов одна история применённых команд - префикс другой
	static boolean appliedHistoriesArePrefixes(Cluster cluster) {
		List<RaftNode> nodes = cluster.getNodes();
		for (RaftNode a : nodes) {
			for (RaftNode b : nodes) {
				List<String> x = a.getAppliedCommands();
				List<String> y = b.getAppliedCommands();
				int common = Math.min(x.size(), y.size());
				if (!x.subList(0, common).equals(y.subList(0, common))) {
					return false;
				}
			}
		}
		return true;
	}
}
