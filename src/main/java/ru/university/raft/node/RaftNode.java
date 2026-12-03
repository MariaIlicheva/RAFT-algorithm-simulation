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

	// очередь входящих сообщений, куда кладут все, кто хочет что то сообщить этому узлу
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

    // только когда state == LEADER
    private final Map<Integer, Integer> tryIndex = new HashMap<>(); //с какой записи пробовать отправлять фоловеру
    private final Map<Integer, Integer> correctIndex = new HashMap<>(); //до какой записи точно все правильно у фоловера

	public RaftNode(int id, List<Integer> peers, Network network) {
        this.id = id;
        this.peers = peers;
        this.network = network;
    }

	private void getNewElectionTimeout() {
		electionTimeout = randomElectionTimeout();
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

	private boolean isMajority(int count) {
		return (count >= (peers.size() + 1) / 2 + 1);
	}
	
	private void becomeFollower() {
		state = NodeState.FOLLOWER;
	} 
	private void becomeCandidate() {
		state = NodeState.CANDIDATE;
		votedFor = id;
		currTerm++;
		leaderId = -1; //тк начались новые выборы то узел не знает пока что новый лидер, сбрасываем
		votesReceived.clear(); // отчищаем список голосов с прошлого раунда
		votesReceived.add(id);
		getNewElectionTimeout();
	} 
	private void becomeLeader() {
		state = NodeState.LEADER;
		leaderId = id;
		tryIndex.clear();
		correctIndex.clear();
		for (int p : peers) {
			//заводим предположение что у узла все синхронно
			tryIndex.put(p, log.size() + 1);
			//и что у узла пока ничего не подствержденно
			correctIndex.put(p, 0);
		}
		System.out.println("узел " + id + " стал лидером, term = " + currTerm);
    	sendHeartbeats();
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
			// если у собеседника терм больше нашего, мы сразу признаем его сильнее
			// и откатываемся в последователи
			stepDown2Follower(message.term()); 
		}
		switch (message) {
			case RequestVote type1 -> handleRequestVote(type1);
			case RequestVoteResponse type2 -> handleRequestVoteResponse(type2);
			case AppendEntries type3 -> handleAppendEntries(type3);
			case AppendEntriesResponse type4 -> handleAppendEntriesResponse(type4);
		}
	}

	private void stepDown2Follower(long newTerm) {
		currTerm = newTerm;
		state = NodeState.FOLLOWER;
		votedFor = -1;
		getNewElectionTimeout();
	}

	private void sendHeartbeats() {
		for (int p : peers) {
			int nextIndex = tryIndex.getOrDefault(p, log.size() + 1);
			int prevLogIndex = nextIndex - 1; //есть ли предыдущая запись у этого узла?
			//достаем терм этой записи, если есть
			long prevLogTerm = prevLogIndex > 0 && prevLogIndex <= log.size() ? log.get(prevLogIndex - 1).term() : 0; 
			network.send(p, new AppendEntries(currTerm, id, prevLogIndex, prevLogTerm, List.of(), commitIndex));
		}
	}

	private void startElection() {
		becomeCandidate();
		System.out.println("узел " + id + " начинает выборы, пока что стал кадидатом, term = " + currTerm);

		int lastLogIndex = log.size(); // сколько записей вообще есть в журнале
		long lastLogTerm = lastLogIndex == 0 ? 0 : log.get(lastLogIndex - 1).term(); // терм последней из них

		for (int p : peers) { // рассылаем остальным параллельно
			network.send(p, new RequestVote(currTerm, id, lastLogIndex, lastLogTerm));
		}
		if (isMajority(votesReceived.size())) { // если кворум достигнут
			becomeLeader();
		}
	}

	private void handleRequestVoteResponse(RequestVoteResponse answer) { // обработка ответов пока узел кандидат
		//если узел уже не кандидат или ответ из другого term, то выходим
		if (state != NodeState.CANDIDATE || answer.term() != currTerm || !answer.voteGranted()) {
			return;
		}
		votesReceived.add(answer.senderId());

		if (isMajority(votesReceived.size())) {
			becomeLeader();
		}
	}

	private void handleRequestVote(RequestVote request) { // обработка запроса голоса от кандидата
		boolean vote = false;
		boolean ok = isLogUpToDate(request.lastLogIndex(), request.lastLogTerm()); //не хуже ли журнал у кандидата чем у нас?

		if (request.term() == currTerm && (votedFor == -1 || votedFor == request.senderId()) && ok) {
			// если термы совпали, и если ещё не голосовал в этом term, либо уже голосовал именно за этого кандидата, и если журнал кандидата не хуже
			//термы точно должны совпасть, тк до этого они синхронизировались в handleMessage->stepDown2Follower-> currTerm = newTerm
			vote = true;
			votedFor = request.senderId();
			getNewElectionTimeout(); // раз уж увидели живого кандидата, не начинаем выборы сами
		}
		network.send(request.senderId(), new RequestVoteResponse(currTerm, id, vote));
	}
	
	 private boolean isLogUpToDate(int lastLogIndex, long lastLogTerm) {
		int myLastIndex = log.size();
		long myLastTerm = myLastIndex == 0 ? 0 : log.get(myLastIndex - 1).term();

		if (lastLogTerm != myLastTerm) {
			//сначала решаем по термам
			return lastLogTerm > myLastTerm;
		}
		//если равны то по длине журнала
		return lastLogIndex >= myLastIndex;
	}
	
	private void handleAppendEntries(AppendEntries answer) { //обработка hearbear от лидера или репликации журнала
		if (currTerm > answer.term()) {
			//если наш терм больше, то отвечаем лидеру что он устарел
			network.send(answer.senderId(), new AppendEntriesResponse(currTerm, id, false, 0));
			return;
		}
		currTerm = answer.term();
		becomeFollower(); //в любом случае так как пришел лидер
		leaderId = answer.senderId();
		getNewElectionTimeout();

		boolean ok = false; //есть ли у журнала узла та самая запись, с которой лидер просит синхронизироваться
		if (answer.prevLogIndex() == 0 || (answer.prevLogIndex() <= log.size() && log.get(answer.prevLogIndex() - 1).term() == answer.prevLogTerm())) {
			//если нет ничего до, то есть лидер шлет самую первую запись журнала
			// ИЛИ если в журнале узла записано нужное количество записей 
			// И если записей хватает, то проверяем совпадает ли терм с тем, что заявляет лидер
			ok = true;
		}

		if (!ok) {
			//если журнал не совпадает, то отвечаем лидеру что он устарел
			network.send(answer.senderId(), new AppendEntriesResponse(currTerm, id, false, 0));
			return;
		}

		//надо найти первую несовпадающую запись
		List <LogRec> new_entries = answer.entries(); //достаем из присланного сообщения список новых записей от лидера
		// если heartbeat то список пуст
		for (int i = 0; i < new_entries.size(); ++i) {
			int entry_ind = answer.prevLogIndex() + 1 + i; //куда должна встать запись в журнал узла после последней совпадающей записи
			LogRec entry = new_entries.get(i);

			boolean alreadySame = entry_ind <= log.size() && log.get(entry_ind - 1).term() == entry.term();
			if (!alreadySame) {
				//рассхождение в журналах
				while (log.size() >= entry_ind) {
					//удаляем все что после в нашем журнале
					log.remove(log.size() - 1);
				}
				log.add(entry); //добавляем новую правильную
			}
		}

		if (answer.leaderCommit() > commitIndex) { 
			//подтягиваем наши записи до количества закоммиченных у лидера
			commitIndex = answer.leaderCommit() <= log.size() ? answer.leaderCommit() : log.size();
		}
		
		int matchIndex = answer.prevLogIndex() + new_entries.size();
		network.send(answer.senderId(), new AppendEntriesResponse(currTerm, id, true, matchIndex)); //успех
	}


	private void handleAppendEntriesResponse(AppendEntriesResponse answer) { //лидер обрабатывает ответы последователей
		if (state != NodeState.LEADER || answer.term() != currTerm) {
			return;
		}

		if (answer.success()) {
			//если фоловер согласен, то его журнал совпадает с журналом лидера
			correctIndex.put(answer.senderId(), answer.matchIndex());
			tryIndex.put(answer.senderId(), answer.matchIndex()+1);
			//то есть в следующий раз можно слать этому узлу записи после answer.matchIndex() индекса

		} else {
			//если фоловер отказал, откатываемсч на шаг назад
			int curr = tryIndex.get(answer.senderId());
			tryIndex.put(answer.senderId(), Math.max(curr - 1, 1));
		}
	}


	
}