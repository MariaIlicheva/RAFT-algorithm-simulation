package ru.university.raft;

import ru.university.raft.cluster.Cluster;
import ru.university.raft.node.RaftNode;

import java.util.concurrent.TimeUnit;

public class App {
    public static void main(String[] args) throws InterruptedException {
        Cluster cluster = new Cluster(5);
        cluster.start();

        TimeUnit.SECONDS.sleep(1);
        printStatus(cluster, "Начальное состояние");

        RaftNode leader = cluster.findLeader();
        if (leader != null) {
            System.out.println("Отключаем лидера (узел " + leader.getId() + ") от сети, смотрим на переизбрание...");
            cluster.isolate(leader.getId());
        }

        TimeUnit.SECONDS.sleep(1);
        printStatus(cluster, "После отказа лидера");

        cluster.stop();
    }

    private static void printStatus(Cluster cluster, String label) {
        System.out.println("--- " + label + " ---");
        for (RaftNode node : cluster.getNodes()) {
            System.out.printf("Узел %d: состояние=%s, term=%d, votedFor=%d%n",
                    node.getId(), node.getState(), node.getCurrTerm(), node.getVotedFor());
        }
    }
}
