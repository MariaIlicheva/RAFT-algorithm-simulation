package ru.university.raft;

import ru.university.raft.node.RaftNode;

public class App {
    public static void main(String[] args) {
        RaftNode node = new RaftNode(1);
		RaftNode node1 = new RaftNode(2);
        System.out.println("Узел " + node.getId() + " создан, состояние: " + node.getState());
		System.out.println("Узел " + node1.getId() + " создан, состояние: " + node1.getState());
    }
}