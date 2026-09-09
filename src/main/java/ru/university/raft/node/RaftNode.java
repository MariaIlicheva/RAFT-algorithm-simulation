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

	private static final long HEARTBEAT_INTERVAL = 50;

    private final int id;
    private volatile NodeState state = NodeState.FOLLOWER; // текущая роль, по умолчанию - последователь
    private volatile long currTerm = 0; // номер текущего рауда выборов
	private volatile int votedFor = -1; // id за которого проголосовал
	private volatile int leaderId = -1; // !!! кого узел сам считает текущим лидером
	private volatile boolean isAlive = true; // показатель жив ли узел

	private final List<Integer> peers; // id остальных узлов кластера
	private final Network network; // ссылка на общий объект сети

	//очередь входящих сообщений, куда кладут все, кто хочет что то сообщить этому узлу
	// сам узел читает из нее в своем цикле run()
	private final BlockingQueue<Message> inbox = new LinkedBlockingQueue<>();

	private final List<LogRec> log = new ArrayList<>(); // журнал команд
    private volatile int commitIndex = 0; // что уже точно зафиксированно
    private volatile int lastApplied = 0; // что применено к машине состояний

	private volatile long electionTimeout = randomElectionTimeout(); // случайный таймаут
	private static long randomElectionTimeout() {
        return ThreadLocalRandom.current().nextLong(150, 301);
    }

	// хранит id узлов, которые проголосовали за, используется только в роди кандидата
	// по размеру этого множества определяется набролось ли большинство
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
    public List<LogRec> getLog() {
        return log;
    }
    public int getCommitIndex() {
        return commitIndex;
    }
    public long getElectionTimeout() {
        return electionTimeout;
    }

	private void becomeFollower() {
		state = NodeState.FOLLOWER;
	} 
	private void becomeCandidate() {
		state = NodeState.CANDIDATE;
	} 
	private void becomeLeader() {
		state = NodeState.LEADER;
	}

	public void receive(Message message) {
		inbox.offer(message);
	}
	public void stop() {
		isAlive = false;
	}

	@Override
	public void run() {
		while (isAlive) {
			long timeout = (state == NodeState.LEADER) ? HEARTBEAT_INTERVAL : electionTimeout;
			Message message;

			try {
				message = inbox.poll(timeout, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
			if (message != null) {
				handleMessage(message); // обработка входящего сообщения
			} else {
				// Тайм-аут: лидер шлёт heartbeat, остальные считают лидера потерянным
				if (state == NodeState.LEADER) {
					sendHeartbeats(); // либо лидер рассылает heartbeat
				} else {
					startElection(); // либо начинаются выборы
				}
			}
		}
	}

	private void handleMessage(Message message) {
		if (message.term() > currTerm) {
			// если у собеседника терм больше нашего, мы сразу признаем его правоту
			// и откатываемся в последователи
			stepDown(message.term()); 
		}
		switch (message) {
			case RequestVote t1 -> handleRequestVote(t1);
			case RequestVoteResponse t2 -> handleRequestVoteResponse(t2);
			case AppendEntries t3 -> handleAppendEntries(t3);
			case AppendEntriesResponse t4 -> handleAppendEntriesResponse(t4);
		}
	}

	private void stepDown(long newTerm) {
		currTerm = newTerm;
		state = NodeState.FOLLOWER;
		votedFor = -1;
		resetElectionTimeout();
	}

	private boolean isMajority(int count) {
		return count >= (peers.size() + 1) / 2 + 1;
	}



	private void sendHeartbeats() {
		for (int p : peers) {
			int nextIndex = tryIndex.getOrDefault(p, log.size() + 1);
			int prevLogIndex = nextIndex - 1;
			long prevLogTerm = prevLogIndex > 0 && prevLogIndex <= log.size() ? log.get(prevLogIndex - 1).term() : 0;
			network.send(p, new AppendEntries(currTerm, id, prevLogIndex, prevLogTerm, List.of(), commitIndex));
		}
	}

}