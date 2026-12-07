package ru.university.raft;

import org.junit.jupiter.api.Test;
import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.LogRec;
import ru.university.raft.node.RaftNode;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.university.raft.RaftTestUtils.allAliveNodesApplied;
import static ru.university.raft.RaftTestUtils.appliedHistoriesArePrefixes;
import static ru.university.raft.RaftTestUtils.awaitLeader;
import static ru.university.raft.RaftTestUtils.awaitTrue;

// пункт 2: падения и перезапуски, разделение сети, потеря и дублирование сообщений
class FaultToleranceTest {

	@Test
	void committedDataSurvivesLeaderCrashAndRestart() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			assertEquals("OK", cluster.execute("PUT a 1", 5000));
			RaftNode oldLeader = awaitLeader(cluster, 3000);
			assertNotNull(oldLeader);
			int oldLeaderId = oldLeader.getId();
			long termBeforeCrash = oldLeader.getCurrTerm();
			List<LogRec> logBeforeCrash = oldLeader.getLog();

			cluster.crashNode(oldLeaderId);
			assertEquals("OK", cluster.execute("PUT b 2", 5000), "оставшиеся 4 узла должны выбрать лидера и работать дальше");
			assertNotEquals(oldLeaderId, cluster.getLeader().getId());

			cluster.restartNode(oldLeaderId);
			RaftNode restarted = cluster.getNode(oldLeaderId);
			assertTrue(restarted.getCurrTerm() >= termBeforeCrash, "терм должен восстановиться из storage");
			assertTrue(restarted.getLog().size() >= logBeforeCrash.size(), "журнал должен восстановиться из storage");

			// перезапущенный узел догоняет остальных и заново применяет журнал к пустой машине состояний
			assertTrue(awaitTrue(() -> allAliveNodesApplied(cluster, 2), 5000));
			assertEquals(List.of("PUT a 1", "PUT b 2"), restarted.getAppliedCommands());
			assertEquals("1", cluster.execute("GET a", 5000));
			assertEquals("2", cluster.execute("GET b", 5000));
		} finally {
			cluster.stop();
		}
	}

	@Test
	void clusterSurvivesMinorityCrash() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			awaitLeader(cluster, 3000);
			RaftNode leader = cluster.getLeader();
			// роняем двух фоловеров: 3 из 5 - всё ещё большинство
			int crashedCount = 0;
			for (RaftNode node : cluster.getNodes()) {
				if (node != leader && crashedCount < 2) {
					cluster.crashNode(node.getId());
					crashedCount++;
				}
			}
			assertEquals("OK", cluster.execute("PUT x 42", 5000));
			assertEquals("42", cluster.execute("GET x", 5000));
		} finally {
			cluster.stop();
		}
	}

	@Test
	void clusterStopsWithoutMajority() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			assertEquals("OK", cluster.execute("PUT x 1", 5000));
			RaftNode leader = cluster.getLeader();
			int crashedCount = 0;
			for (RaftNode node : cluster.getNodes()) {
				if (node != leader && crashedCount < 3) {
					cluster.crashNode(node.getId());
					crashedCount++;
				}
			}
			// 2 из 5 - не большинство: команда не должна закоммититься
			assertThrows(TimeoutException.class, () -> cluster.execute("PUT x 2", 1500));
		} finally {
			cluster.stop();
		}
	}

	@Test
	void minorityPartitionCannotCommitAndIsOverwrittenAfterHeal() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			assertEquals("OK", cluster.execute("PUT x before", 5000));
			RaftNode oldLeader = cluster.getLeader();
			int oldId = oldLeader.getId();
			int otherId = oldId == 1 ? 2 : 1;

			// старый лидер и один фоловер - меньшинство, остальные трое - большинство
			Set<Integer> minority = Set.of(oldId, otherId);
			Set<Integer> majority = new HashSet<>(Set.of(1, 2, 3, 4, 5));
			majority.removeAll(minority);
			cluster.partition(minority, majority);

			// старый лидер принимает команду, но не может её закоммитить
			CompletableFuture<String> lost = oldLeader.submit("PUT x minority");
			assertThrows(TimeoutException.class, () -> lost.get(1, TimeUnit.SECONDS));

			// большинство выбирает нового лидера и продолжает работать
			assertEquals("OK", cluster.execute("PUT x majority", 5000));
			RaftNode newLeader = cluster.getLeader();
			assertTrue(majority.contains(newLeader.getId()));
			assertTrue(newLeader.getCurrTerm() > oldLeader.getCurrTerm());

			cluster.heal();
			// после слияния старый лидер видит больший терм, становится фоловером,
			// а его незакоммиченная запись перезаписывается журналом нового лидера
			assertTrue(awaitTrue(() -> allAliveNodesApplied(cluster, 2), 5000));
			for (RaftNode node : cluster.getNodes()) {
				assertFalse(node.getAppliedCommands().contains("PUT x minority"), "узел " + node.getId());
			}
			assertEquals("majority", cluster.execute("GET x", 5000));
			// клиент старого лидера получает отказ, а не ложное "OK"
			assertTrue(awaitTrue(lost::isCompletedExceptionally, 3000));
		} finally {
			cluster.stop();
		}
	}

	@Test
	void worksWithMessageLossAndDuplication() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.setDropProbability(0.2);
		cluster.setDuplicateProbability(0.2);
		cluster.start();
		try {
			for (int i = 0; i < 15; ++i) {
				assertEquals("OK", cluster.execute("PUT k" + i + " v" + i, 10000));
			}
			for (int i = 0; i < 15; ++i) {
				assertEquals("v" + i, cluster.execute("GET k" + i, 10000));
			}
			assertTrue(appliedHistoriesArePrefixes(cluster), "истории применённых команд не должны расходиться");
		} finally {
			cluster.stop();
		}
	}

	@Test
	void randomCrashesKeepHistoriesConsistent() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			Random random = new Random(42);
			for (int round = 0; round < 6; ++round) {
				int victim = 1 + random.nextInt(5);
				cluster.crashNode(victim);
				assertEquals("OK", cluster.execute("PUT round " + round, 10000));
				cluster.restartNode(victim);
				assertTrue(appliedHistoriesArePrefixes(cluster), "раунд " + round);
			}
			assertTrue(awaitTrue(() -> allAliveNodesApplied(cluster, 6), 5000));
			assertEquals("5", cluster.execute("GET round", 5000));
		} finally {
			cluster.stop();
		}
	}
}
