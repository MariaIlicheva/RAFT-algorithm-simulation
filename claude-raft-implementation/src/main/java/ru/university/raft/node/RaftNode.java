package ru.university.raft.node;

import ru.university.raft.message.AppendEntries;
import ru.university.raft.message.AppendEntriesResponse;
import ru.university.raft.message.Message;
import ru.university.raft.message.RequestVote;
import ru.university.raft.message.RequestVoteResponse;
import ru.university.raft.network.Network;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class RaftNode implements Runnable {

    private static final long HEARTBEAT_INTERVAL_MS = 50;

    private final int id; //запрет на любые изменения
    private final List<Integer> peers; //id остальных узлов кластера
    private final Network network;
    private final BlockingQueue<Message> inbox = new LinkedBlockingQueue<>();

	//изменения переменной в одном потоке сразу видны другим потокам
    private volatile NodeState state = NodeState.FOLLOWER;
    private volatile long currTerm = 0;
	private volatile int votedFor = -1; //еще не голосовал
	private volatile int leaderId = -1; //кого текущий узел считает лидером (для наблюдения)
	private volatile boolean running = true;

	private final List<LogEntry> log = new ArrayList<>();
    private volatile int commitIndex = 0;
    private volatile int lastApplied = 0;

	private volatile long electionTimeout = randomElectionTimeout();
	private static long randomElectionTimeout() {
        return ThreadLocalRandom.current().nextLong(150, 301);
    }

    //только когда state == CANDIDATE
    private final Set<Integer> votesReceived = new HashSet<>();

    //только когда state == LEADER
    private final Map<Integer, Integer> tryIndex = new HashMap<>(); //с какой записи пробовать отправлять фоловеру
    private final Map<Integer, Integer> correctIndex = new HashMap<>(); //до какой записи точно все правильно у фоловера


    public RaftNode(int id, List<Integer> peers, Network network) {
        this.id = id;
        this.peers = peers;
        this.network = network;
    }
    public int getId() {
        return id;
    }
    public NodeState getState() {
        return state;
    }
    public long getCurrTerm() {
        return currTerm;
    }
    public int getVotedFor() {
        return votedFor;
    }
    public int getLeaderId() {
        return leaderId;
    }
    public List<LogEntry> getLog() {
        return log;
    }
    public int getCommitIndex() {
        return commitIndex;
    }
    public long getElectionTimeout() {
        return electionTimeout;
    }

    // Сообщение просто кладётся в очередь узла; обрабатывает его уже
    // собственный поток узла в run(), поэтому состояние узла меняет
    // только один поток и явные блокировки не нужны.
    public void receive(Message message) {
        inbox.offer(message);
    }

    public void stop() {
        running = false;
    }

    @Override
    public void run() {
        while (running) {
            long timeout = (state == NodeState.LEADER) ? HEARTBEAT_INTERVAL_MS : electionTimeout;
            Message message;
            try {
                message = inbox.poll(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (message == null) {
                // Тайм-аут: лидер шлёт heartbeat, остальные считают лидера потерянным.
                if (state == NodeState.LEADER) {
                    sendHeartbeats();
                } else {
                    startElection();
                }
            } else {
                handleMessage(message);
            }
        }
    }

    private void handleMessage(Message message) {
        if (message.term() > currTerm) {
            stepDown(message.term());
        }
        switch (message) {
            case RequestVote rv -> handleRequestVote(rv);
            case RequestVoteResponse rvr -> handleRequestVoteResponse(rvr);
            case AppendEntries ae -> handleAppendEntries(ae);
            case AppendEntriesResponse aer -> handleAppendEntriesResponse(aer);
        }
    }

    private void stepDown(long newTerm) {
        currTerm = newTerm;
        state = NodeState.FOLLOWER;
        votedFor = -1;
        resetElectionTimeout();
    }

    private void resetElectionTimeout() {
        electionTimeout = randomElectionTimeout();
    }

    private void startElection() {
        currTerm++;
        state = NodeState.CANDIDATE;
        votedFor = id;
        leaderId = -1;
        votesReceived.clear();
        votesReceived.add(id);
        resetElectionTimeout();

        System.out.println("Узел " + id + ": начинаю выборы, term = " + currTerm);

        int lastLogIndex = log.size();
        long lastLogTerm = lastLogIndex == 0 ? 0 : log.get(lastLogIndex - 1).term();
        for (int peer : peers) {
            network.send(peer, new RequestVote(currTerm, id, lastLogIndex, lastLogTerm));
        }
        if (hasMajority(votesReceived.size())) { // кластер из одного узла
            becomeLeader();
        }
    }

    private void handleRequestVote(RequestVote rv) {
        boolean voteGranted = false;
        if (rv.term() == currTerm
                && (votedFor == -1 || votedFor == rv.senderId())
                && isCandidateLogUpToDate(rv.lastLogIndex(), rv.lastLogTerm())) {
            voteGranted = true;
            votedFor = rv.senderId();
            resetElectionTimeout();
        }
        network.send(rv.senderId(), new RequestVoteResponse(currTerm, id, voteGranted));
    }

    private boolean isCandidateLogUpToDate(int candidateLastLogIndex, long candidateLastLogTerm) {
        int myLastLogIndex = log.size();
        long myLastLogTerm = myLastLogIndex == 0 ? 0 : log.get(myLastLogIndex - 1).term();
        if (candidateLastLogTerm != myLastLogTerm) {
            return candidateLastLogTerm > myLastLogTerm;
        }
        return candidateLastLogIndex >= myLastLogIndex;
    }

    private void handleRequestVoteResponse(RequestVoteResponse rvr) {
        if (state != NodeState.CANDIDATE || rvr.term() != currTerm || !rvr.voteGranted()) {
            return;
        }
        votesReceived.add(rvr.senderId());
        if (hasMajority(votesReceived.size())) {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        state = NodeState.LEADER;
        leaderId = id;
        tryIndex.clear();
        correctIndex.clear();
        for (int peer : peers) {
            tryIndex.put(peer, log.size() + 1);
            correctIndex.put(peer, 0);
        }
        System.out.println("Узел " + id + ": стал лидером, term = " + currTerm);
        sendHeartbeats();
    }

    private void sendHeartbeats() {
        for (int peer : peers) {
            int nextIndex = tryIndex.getOrDefault(peer, log.size() + 1);
            int prevLogIndex = nextIndex - 1;
            long prevLogTerm = prevLogIndex > 0 && prevLogIndex <= log.size()
                    ? log.get(prevLogIndex - 1).term()
                    : 0;
            network.send(peer, new AppendEntries(currTerm, id, prevLogIndex, prevLogTerm, List.of(), commitIndex));
        }
    }

    private void handleAppendEntries(AppendEntries ae) {
        if (ae.term() < currTerm) {
            network.send(ae.senderId(), new AppendEntriesResponse(currTerm, id, false, 0));
            return;
        }
        // Лидер с term >= нашего — подчиняемся, даже если сами были кандидатом.
        currTerm = ae.term();
        state = NodeState.FOLLOWER;
        leaderId = ae.senderId();
        resetElectionTimeout();

        boolean logOk = ae.prevLogIndex() == 0
                || (ae.prevLogIndex() <= log.size() && log.get(ae.prevLogIndex() - 1).term() == ae.prevLogTerm());
        if (!logOk) {
            network.send(ae.senderId(), new AppendEntriesResponse(currTerm, id, false, 0));
            return;
        }
        if (ae.leaderCommit() > commitIndex) {
            commitIndex = Math.min(ae.leaderCommit(), log.size());
        }
        network.send(ae.senderId(), new AppendEntriesResponse(currTerm, id, true, ae.prevLogIndex()));
    }

    private void handleAppendEntriesResponse(AppendEntriesResponse aer) {
        if (state != NodeState.LEADER || aer.term() != currTerm) {
            return;
        }
        if (aer.success()) {
            correctIndex.put(aer.senderId(), aer.matchIndex());
            tryIndex.put(aer.senderId(), aer.matchIndex() + 1);
        } else {
            tryIndex.merge(aer.senderId(), -1, (oldValue, delta) -> Math.max(1, oldValue + delta));
        }
    }

    private boolean hasMajority(int count) {
        return count >= (peers.size() + 1) / 2 + 1;
    }
}
