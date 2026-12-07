package ru.university.raft.node;

import ru.university.raft.message.AppendEntries;
import ru.university.raft.message.AppendEntriesResponse;
import ru.university.raft.message.ClientRequest;
import ru.university.raft.message.Message;
import ru.university.raft.message.RequestVote;
import ru.university.raft.message.RequestVoteResponse;
import ru.university.raft.network.Network;
import ru.university.raft.state_logic.KVStateMachine;
import ru.university.raft.state_logic.StateMachine;
import ru.university.raft.storage.MemoryStorage;
import ru.university.raft.storage.Storage;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class RaftNode implements Runnable {

	private static final long HEARTBEAT_INTERVAL = 50;
	private static final int MAX_ENTRIES_PER_MESSAGE = 64; // сколько записей максимум отправляем в одном AppendEntries

    private final int id;
    private volatile NodeState state = NodeState.FOLLOWER; // текущая роль, по умолчанию - последователь
    private volatile long currTerm; // номер текущего рауда выборов (persistent, восстанавливается из storage)
	private volatile int votedFor; // id за которого проголосовал (persistent)
	private volatile int leaderId = -1; // кого узел сам считает текущим лидером
	private volatile boolean isAlive = true; // показатель жив ли узел

	private final List<Integer> peers; // id остальных узлов кластера
	private final Network network; // ссылка на общий объект сети
	private final Storage storage; // "диск": term, votedFor и журнал переживают падение узла
	private final StateMachine stateMachine; // к ней применяются закоммиченные команды

	// очередь входящих сообщений, куда кладут все, кто хочет что то сообщить этому узлу
	// сам узел читает из нее в своем цикле run()
	private final BlockingQueue<Message> inbox = new LinkedBlockingQueue<>();

	private final List<LogRec> log; // журнал команд, лежит внутри storage
    private volatile int commitIndex = 0; // что уже точно зафиксированно
    private volatile int lastApplied = 0; // что применено к машине состояний

	// история применённых команд (без no-op), нужна тестам для проверки,
	// что все узлы применили одно и то же в одном и том же порядке
	private final List<String> appliedCommands = new CopyOnWriteArrayList<>();

	// момент времени (мс), когда сработает таймер:
	// у лидера - пора слать heartbeat, у остальных - пора начинать выборы
	private long deadline;

	private static long randomElectionTimeout() {
        return ThreadLocalRandom.current().nextLong(150, 301);
    }

	// хранит id узлов, которые проголосовали за, используется только в роди кандидата
	// по размеру этого множества определяется набролось ли большинство
	private final Set<Integer> votesReceived = new HashSet<>();

    // только когда state == LEADER
    private final Map<Integer, Integer> tryIndex = new HashMap<>(); //с какой записи пробовать отправлять фоловеру (nextIndex в статье)
    private final Map<Integer, Integer> correctIndex = new HashMap<>(); //до какой записи точно все правильно у фоловера (matchIndex в статье)

	// только у лидера: индекс записи в журнале -> ответ клиенту, который ждёт её применения
	private final Map<Integer, CompletableFuture<String>> pendingRequests = new HashMap<>();

	public RaftNode(int id, List<Integer> peers, Network network) {
		this(id, peers, network, new MemoryStorage(), new KVStateMachine());
	}

	public RaftNode(int id, List<Integer> peers, Network network, Storage storage, StateMachine stateMachine) {
        this.id = id;
        this.peers = List.copyOf(peers);
        this.network = network;
		this.storage = storage;
		this.stateMachine = stateMachine;

		// после перезапуска узел помнит свой терм, голос и журнал,
		// а commitIndex/lastApplied начинаются с нуля: лидер сообщит, что закоммичено,
		// и узел заново применит журнал к пустой машине состояний
		this.currTerm = storage.getCurrentTerm();
		this.votedFor = storage.getVotedFor();
		this.log = storage.log();
		resetElectionTimer();
    }

	private static long now() {
		return System.nanoTime() / 1_000_000; // монотонное время в мс, не зависит от перевода часов
	}

	private void resetElectionTimer() {
		deadline = now() + randomElectionTimeout();
	}

	// терм и голос всегда меняем через этот метод, чтобы они сразу попадали в storage
	private void persistTermAndVote(long term, int vote) {
		storage.saveTermAndVote(term, vote);
		currTerm = term;
		votedFor = vote;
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
    public List<LogRec> getLog() {
        return List.copyOf(log); // копия, чтобы снаружи нельзя было испортить журнал
    }
    public int getCommitIndex() {
        return commitIndex;
    }
	public int getLastApplied() {
		return lastApplied;
	}
	public List<String> getAppliedCommands() {
		return List.copyOf(appliedCommands);
	}
	public boolean isAlive() {
		return isAlive;
	}

	private boolean isMajority(int count) {
		return (count >= (peers.size() + 1) / 2 + 1);
	}

	private void becomeFollower() {
		if (state == NodeState.LEADER) {
			failPendingRequests();
		}
		state = NodeState.FOLLOWER;
	}
	private void becomeCandidate() {
		state = NodeState.CANDIDATE;
		persistTermAndVote(currTerm + 1, id); // новый терм и голос за себя сохраняем до рассылки RequestVote
		leaderId = -1; //тк начались новые выборы то узел не знает пока что новый лидер, сбрасываем
		votesReceived.clear(); // отчищаем список голосов с прошлого раунда
		votesReceived.add(id);
		resetElectionTimer();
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

		// no-op в своём терме: как только он закоммитится,
		// вместе с ним закоммитятся и все записи прошлых лидеров перед ним
		log.add(new LogRec(currTerm, LogRec.NO_OP));
		advanceCommitIndex(); // в кластере из одного узла запись коммитится сразу
		sendHeartbeats();
	}

	// клиентский API: можно вызывать из любого потока
	public CompletableFuture<String> submit(String command) {
		CompletableFuture<String> result = new CompletableFuture<>();
		if (!isAlive) {
			result.completeExceptionally(new NotLeaderException(-1));
			return result;
		}
		inbox.offer(new ClientRequest(command, result));
		return result;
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
			long wait = Math.max(1, deadline - now());
			Message message;

			try {
				message = inbox.poll(wait, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
			if (!isAlive) {
				break;
			}
			if (message != null) {
				handleMessage(message); // обработка входящего сообщения
			}
			// таймер проверяем после каждого сообщения: раньше ожидание начиналось заново с любым
			// сообщением, и поток посторонних сообщений мог бесконечно откладывать выборы
			if (now() >= deadline) {
				if (state == NodeState.LEADER) {
					sendHeartbeats(); // либо лидер рассылает heartbeat
				} else {
					startElection(); // либо начинаются выборы
				}
			}
		}
		shutdown();
	}

	// узел остановлен: всем, кто ждёт ответа, сообщаем, что ответа не будет
	private void shutdown() {
		failPendingRequests();
		Message message;
		while ((message = inbox.poll()) != null) {
			if (message instanceof ClientRequest request) {
				request.result().completeExceptionally(new NotLeaderException(-1));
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
			case ClientRequest type5 -> handleClientRequest(type5);
		}
	}

	private void stepDown2Follower(long newTerm) {
		persistTermAndVote(newTerm, -1);
		leaderId = -1; // в новом терме лидер пока неизвестен
		if (state != NodeState.FOLLOWER) {
			becomeFollower();
			resetElectionTimer(); // у бывшего лидера таймер был настроен на heartbeat
		}
	}

	private void sendHeartbeats() {
		// heartbeat и репликация - одно и то же сообщение:
		// если фоловер отстаёт, лидер сразу шлёт ему недостающие записи
		for (int p : peers) {
			sendAppendEntries(p);
		}
		deadline = now() + HEARTBEAT_INTERVAL;
	}

	private void sendAppendEntries(int peer) {
		int nextIndex = tryIndex.getOrDefault(peer, log.size() + 1);
		int prevLogIndex = nextIndex - 1; //есть ли предыдущая запись у этого узла?
		//достаем терм этой записи, если есть
		long prevLogTerm = prevLogIndex > 0 ? log.get(prevLogIndex - 1).term() : 0;

		// записи с nextIndex до конца журнала, но не больше MAX_ENTRIES_PER_MESSAGE за раз
		int lastIndex = Math.min(log.size(), prevLogIndex + MAX_ENTRIES_PER_MESSAGE);
		List<LogRec> entries = nextIndex <= log.size() ? List.copyOf(log.subList(prevLogIndex, lastIndex)) : List.of();

		network.send(peer, new AppendEntries(currTerm, id, prevLogIndex, prevLogTerm, entries, commitIndex));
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
		votesReceived.add(answer.senderId()); // множество: повторный ответ того же узла не посчитается дважды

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
			persistTermAndVote(currTerm, request.senderId()); // голос сохраняем до ответа, иначе после перезапуска можно проголосовать дважды
			resetElectionTimer(); // раз уж отдали голос живому кандидату, не начинаем выборы сами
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
		becomeFollower(); //в любом случае так как пришел лидер (терм уже выровнен в handleMessage)
		leaderId = answer.senderId();
		resetElectionTimer();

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

		// последняя запись, про которую мы точно знаем, что она совпадает с лидером
		int matchIndex = answer.prevLogIndex() + new_entries.size();

		if (answer.leaderCommit() > commitIndex) {
			// подтягиваем commitIndex к лидерскому, но не дальше matchIndex:
			// записи после matchIndex могут быть старым мусором, который лидер ещё не успел перезаписать,
			// поэтому ограничиваем именно matchIndex, а не log.size()
			int newCommit = Math.min(answer.leaderCommit(), matchIndex);
			if (newCommit > commitIndex) {
				commitIndex = newCommit;
				applyCommitted();
			}
		}

		network.send(answer.senderId(), new AppendEntriesResponse(currTerm, id, true, matchIndex)); //успех
	}


	private void handleAppendEntriesResponse(AppendEntriesResponse answer) { //лидер обрабатывает ответы последователей
		if (state != NodeState.LEADER || answer.term() != currTerm) {
			return;
		}
		int peer = answer.senderId();

		if (answer.success()) {
			//если фоловер согласен, то его журнал совпадает с журналом лидера до answer.matchIndex()
			// max: сообщения могут приходить не по порядку или дублироваться,
			// и старый ответ не должен откатить уже подтверждённый прогресс
			int match = Math.max(correctIndex.getOrDefault(peer, 0), answer.matchIndex());
			correctIndex.put(peer, match);
			tryIndex.put(peer, Math.max(tryIndex.getOrDefault(peer, 1), match + 1));
			//то есть в следующий раз можно слать этому узлу записи после match

			advanceCommitIndex();

			if (tryIndex.get(peer) <= log.size()) {
				sendAppendEntries(peer); // фоловер ещё отстаёт - досылаем следующую порцию, не дожидаясь heartbeat
			}
		} else {
			//если фоловер отказал, откатываемся на шаг назад, но не ниже того, что уже точно совпадает
			int curr = tryIndex.getOrDefault(peer, log.size() + 1);
			int next = Math.max(curr - 1, correctIndex.getOrDefault(peer, 0) + 1);
			tryIndex.put(peer, Math.max(next, 1));
			sendAppendEntries(peer); // сразу пробуем с более ранней записи
		}
	}

	// лидер ищет наибольший N, который есть у большинства, и коммитит его
	private void advanceCommitIndex() {
		for (int n = log.size(); n > commitIndex; --n) {
			if (log.get(n - 1).term() != currTerm) {
				// лидер коммитит по подсчёту реплик только записи СВОЕГО терма (раздел 5.4.2, Figure 8);
				// термы в журнале не убывают, поэтому ниже тоже будут только старые термы
				break;
			}
			int count = 1; // сам лидер
			for (int p : peers) {
				if (correctIndex.getOrDefault(p, 0) >= n) {
					count++;
				}
			}
			if (isMajority(count)) {
				commitIndex = n; // вместе с N коммитятся и все записи перед ним
				applyCommitted();
				break;
			}
		}
	}

	// применяем к машине состояний всё, что закоммичено, но ещё не применено (на всех узлах)
	private void applyCommitted() {
		while (lastApplied < commitIndex) {
			lastApplied++;
			LogRec entry = log.get(lastApplied - 1);
			String result = null;
			if (!entry.isNoOp()) {
				byte[] output = stateMachine.apply(entry.command().getBytes(StandardCharsets.UTF_8));
				result = output == null ? null : new String(output, StandardCharsets.UTF_8);
				appliedCommands.add(entry.command());
			}
			// если это команда, которую ждёт клиент этого лидера, - отвечаем ему
			CompletableFuture<String> waiting = pendingRequests.remove(lastApplied);
			if (waiting != null) {
				waiting.complete(result);
			}
		}
	}

	private void handleClientRequest(ClientRequest request) {
		if (state != NodeState.LEADER) {
			// команды принимает только лидер; клиенту подсказываем, кого мы считаем лидером
			request.result().completeExceptionally(new NotLeaderException(leaderId));
			return;
		}
		log.add(new LogRec(currTerm, request.command()));
		pendingRequests.put(log.size(), request.result());
		advanceCommitIndex(); // для кластера из одного узла
		for (int p : peers) {
			sendAppendEntries(p); // реплицируем сразу, не дожидаясь heartbeat
		}
	}

	// лидер перестал быть лидером: его незакоммиченные записи могут быть перезаписаны новым лидером,
	// поэтому честного ответа клиентам он дать уже не может
	private void failPendingRequests() {
		if (pendingRequests.isEmpty()) {
			return;
		}
		List<CompletableFuture<String>> waiting = new ArrayList<>(pendingRequests.values());
		pendingRequests.clear();
		for (CompletableFuture<String> f : waiting) {
			f.completeExceptionally(new NotLeaderException(leaderId));
		}
	}

}
