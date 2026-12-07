package ru.university.raft;

import org.junit.jupiter.api.Test;
import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.NotLeaderException;
import ru.university.raft.node.RaftNode;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.university.raft.RaftTestUtils.allAliveNodesApplied;
import static ru.university.raft.RaftTestUtils.awaitLeader;
import static ru.university.raft.RaftTestUtils.awaitTrue;

// пункт 1: коммит, применение к машине состояний, KV-хранилище, клиентский API
class ReplicationTest {

	@Test
	void kvCommandsReturnResults() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			assertEquals("OK", cluster.execute("PUT city Saint Petersburg", 5000));
			assertEquals("Saint Petersburg", cluster.execute("GET city", 5000), "значение с пробелами должно сохраниться целиком");
			assertEquals("OK", cluster.execute("DELETE city", 5000));
			assertNull(cluster.execute("GET city", 5000), "после DELETE ключа быть не должно");
			assertTrue(cluster.execute("INCREMENT x", 5000).startsWith("ERROR"));
		} finally {
			cluster.stop();
		}
	}

	@Test
	void allNodesApplySameCommandsInSameOrder() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			List<String> commands = new ArrayList<>();
			for (int i = 0; i < 30; ++i) {
				String command = "PUT key" + (i % 7) + " " + i;
				commands.add(command);
				assertEquals("OK", cluster.execute(command, 5000));
			}
			// ответ клиенту приходит, когда команда применена на лидере;
			// фоловеры узнают о коммите со следующим AppendEntries
			assertTrue(awaitTrue(() -> allAliveNodesApplied(cluster, commands.size()), 3000),
					"все узлы должны применить одни и те же команды");
			for (RaftNode node : cluster.getNodes()) {
				assertEquals(commands, node.getAppliedCommands(), "узел " + node.getId());
			}
		} finally {
			cluster.stop();
		}
	}

	@Test
	void followerRejectsClientCommandAndPointsToLeader() throws Exception {
		Cluster cluster = new Cluster(5);
		cluster.start();
		try {
			RaftNode leader = awaitLeader(cluster, 3000);
			assertNotNull(leader);
			// ждём, пока все фоловеры узнают лидера из heartbeat
			assertTrue(awaitTrue(() -> cluster.getNodes().stream()
					.allMatch(n -> n.getLeaderId() == leader.getId()), 3000));

			RaftNode follower = cluster.getNodes().stream().filter(n -> n != leader).findFirst().orElseThrow();
			ExecutionException e = assertThrows(ExecutionException.class,
					() -> follower.submit("PUT a 1").get(1, TimeUnit.SECONDS));
			NotLeaderException notLeader = assertInstanceOf(NotLeaderException.class, e.getCause());
			assertEquals(leader.getId(), notLeader.getLeaderHint());
		} finally {
			cluster.stop();
		}
	}

	@Test
	void singleNodeClusterCommitsAlone() throws Exception {
		Cluster cluster = new Cluster(1);
		cluster.start();
		try {
			assertEquals("OK", cluster.execute("PUT a 1", 3000));
			assertEquals("1", cluster.execute("GET a", 3000));
		} finally {
			cluster.stop();
		}
	}
}
