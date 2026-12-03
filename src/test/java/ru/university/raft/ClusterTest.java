package ru.university.raft;


import org.junit.jupiter.api.Test;
import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.NodeState;
import ru.university.raft.node.RaftNode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterTest {
	/*  тест без изоляции узлов

    @Test
    void clusterElectsExactlyOneLeader() throws InterruptedException { //пробрасывание исключения наверх
        Cluster cluster = new Cluster(13); //создали потоки но еще не запустили
        cluster.start(); //запустили потоки
        try {
            RaftNode leader = awaitLeader(cluster, 3000);
            assertNotNull(leader, "кластер не успел выбрать лидера за данное время");

			//нужно убедиться что лидер правда один
            long leadersCount = cluster.getNodes().stream().filter(node -> node.getState() == NodeState.LEADER).count(); 
            assertEquals(1, leadersCount, "в кластере должен быть ровно один лидер");
        } finally {
            cluster.stop();
        }
    }
	*/

    private RaftNode awaitLeader(Cluster cluster, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs; //текущее время + определенный таймаут
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = cluster.getLeader();
            if (leader != null) { //если лидер нашелся, выходим
                return leader;
            }
            Thread.sleep(20); //если нет, делаем паузу и пробуем еще раз
        }
        return null;
    }
	

	@Test //тест с изоляцией
	void clusterReElectsLeaderAfterIsolation() throws InterruptedException {
		Cluster cluster = new Cluster(13);
		cluster.start();
		try {
			RaftNode firstLeader = awaitLeader(cluster, 3000);
			assertNotNull(firstLeader, "должны найти первого лидера");

			cluster.isolateNode(firstLeader.getId()); //сетевая изоляция лидера
			System.out.println("Лидер " + firstLeader.getId() + " изолирован");

			RaftNode newLeader = awaitLeaderExcept(cluster, firstLeader.getId(), 3000); 
			assertNotNull(newLeader, "после изоляции старого лидера должен найтись новый");
			assertTrue(newLeader.getCurrTerm() > firstLeader.getCurrTerm(), "новый лидер должен быть избран в более позднем term");

		} finally {
			cluster.stop();
		}
	}

	private RaftNode awaitLeaderExcept(Cluster cluster, int excludedId, long timeoutMs) throws InterruptedException {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			for (RaftNode node : cluster.getNodes()) {
				if (node.getId() != excludedId && node.getState() == NodeState.LEADER) { //если узел НЕ тот что мы намеренно исключаем и является лидерои
					return node;
				}
			}
			Thread.sleep(20);
		}
		return null;
	}
}
