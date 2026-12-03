package ru.university.raft.cluster;

import ru.university.raft.network.Network;
import ru.university.raft.node.NodeState;
import ru.university.raft.node.RaftNode;

import java.util.ArrayList;
import java.util.List;

public class Cluster {
	private final List<RaftNode> nodes = new ArrayList<>();
	private final Network network = new Network();
    private final List<Thread> threads = new ArrayList<>();

	public Cluster(int nodeCount) {
		List<Integer> id_list = new ArrayList<>();
		for (int i = 1; i < nodeCount + 1; ++i) {
			id_list.add(i);
		}
		for (int id : id_list) {
			List<Integer> peers = new ArrayList<>(id_list);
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

	public void isolateNode(int id) {
		network.isolate_node(id);
	}
	public void restoreNode(int id) {
		network.remove_isolation(id);
	}

	public RaftNode getLeader() {
		for (RaftNode node : nodes) {
			if (node.getState() == NodeState.LEADER) {
				return node;
			}
		}
		return null;
	}


}