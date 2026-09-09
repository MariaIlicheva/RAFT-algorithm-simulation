package ru.university.raft.cluster;

import ru.university.raft.network.Network;
import ru.university.raft.node.NodeState;
import ru.university.raft.node.RaftNode;

import java.util.ArrayList;
import java.util.List;

// Кластер из нескольких узлов Raft, объединённых общей симулируемой сетью.
// Каждый узел работает в своём потоке.
public class Cluster {

    private final Network network = new Network();
    private final List<RaftNode> nodes = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();

    public Cluster(int nodeCount) {
        List<Integer> ids = new ArrayList<>();
        for (int i = 1; i <= nodeCount; i++) {
            ids.add(i);
        }
        for (int id : ids) {
            List<Integer> peers = new ArrayList<>(ids);
            peers.remove(Integer.valueOf(id));
            RaftNode node = new RaftNode(id, peers, network);
            nodes.add(node);
            network.register(node);
        }
    }

    public void start() {
        for (RaftNode node : nodes) {
            Thread thread = new Thread(node, "raft-node-" + node.getId());
            thread.setDaemon(true);
            threads.add(thread);
            thread.start();
        }
    }

    public void stop() {
        for (RaftNode node : nodes) {
            node.stop();
        }
        for (Thread thread : threads) {
            thread.interrupt();
        }
        network.shutdown();
    }

    public List<RaftNode> getNodes() {
        return nodes;
    }

    public RaftNode findLeader() {
        for (RaftNode node : nodes) {
            if (node.getState() == NodeState.LEADER) {
                return node;
            }
        }
        return null;
    }

    public void isolate(int nodeId) {
        network.isolate(nodeId);
    }

    public void restore(int nodeId) {
        network.restore(nodeId);
    }
}
