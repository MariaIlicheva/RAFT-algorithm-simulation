package ru.university.raft;

import org.junit.jupiter.api.Test;
import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.NodeState;
import ru.university.raft.node.RaftNode;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class LeaderElectionTest {

    @Test
    void clusterElectsExactlyOneLeader() throws InterruptedException {
        Cluster cluster = new Cluster(5);
        cluster.start();
        try {
            RaftNode leader = awaitLeader(cluster, 3000);
            assertNotNull(leader, "Кластер должен выбрать лидера");

            long leadersCount = cluster.getNodes().stream()
                    .filter(node -> node.getState() == NodeState.LEADER)
                    .count();
            assertEquals(1, leadersCount, "В кластере должен быть ровно один лидер");
        } finally {
            cluster.stop();
        }
    }

    @Test
    void clusterReElectsLeaderAfterFailure() throws InterruptedException {
        Cluster cluster = new Cluster(5);
        cluster.start();
        try {
            RaftNode firstLeader = awaitLeader(cluster, 3000);
            assertNotNull(firstLeader, "Кластер должен выбрать первого лидера");
            cluster.isolate(firstLeader.getId());

            RaftNode newLeader = awaitLeaderExcluding(cluster, firstLeader.getId(), 3000);
            assertNotNull(newLeader, "После отказа лидера должен избраться новый");
        } finally {
            cluster.stop();
        }
    }

    private RaftNode awaitLeader(Cluster cluster, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = cluster.findLeader();
            if (leader != null) {
                return leader;
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        return null;
    }

    private RaftNode awaitLeaderExcluding(Cluster cluster, int excludedId, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (RaftNode node : cluster.getNodes()) {
                if (node.getId() != excludedId && node.getState() == NodeState.LEADER) {
                    return node;
                }
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        return null;
    }
}
