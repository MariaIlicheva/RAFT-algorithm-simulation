package ru.university.raft.cluster;

import ru.university.raft.network.Network;
import ru.university.raft.node.NodeState;
import ru.university.raft.node.NotLeaderException;
import ru.university.raft.node.RaftNode;
import ru.university.raft.state_logic.KVStateMachine;
import ru.university.raft.storage.MemoryStorage;
import ru.university.raft.storage.Storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Cluster {
	private static final long CLIENT_ATTEMPT_TIMEOUT = 500; // сколько клиент ждёт ответа на одну попытку, мс
	private static final long CLIENT_RETRY_PAUSE = 20; // пауза перед повторной попыткой, мс

	private final List<Integer> ids = new ArrayList<>();
	// CopyOnWriteArrayList: при перезапуске узел заменяется новым объектом, а тесты читают список из другого потока
	private final List<RaftNode> nodes = new CopyOnWriteArrayList<>();
	private final Network network = new Network();
	private final Map<Integer, Thread> threads = new ConcurrentHashMap<>();
	// "диски" узлов живут в кластере, а не в узлах, поэтому переживают падение узла
	private final Map<Integer, Storage> storages = new HashMap<>();
	private final Set<Integer> crashed = ConcurrentHashMap.newKeySet();

	public Cluster(int nodeCount) {
		if (nodeCount < 1) {
			throw new IllegalArgumentException("в кластере должен быть хотя бы один узел");
		}
		for (int i = 1; i < nodeCount + 1; ++i) {
			ids.add(i);
		}
		for (int id : ids) {
			storages.put(id, new MemoryStorage());
			RaftNode node = createNode(id);
			nodes.add(node);
			network.register(node);
		}
	}

	private RaftNode createNode(int id) {
		List<Integer> peers = new ArrayList<>(ids);
		peers.remove(Integer.valueOf(id));
		// машина состояний каждый раз новая: она volatile и восстанавливается повторным применением журнала
		return new RaftNode(id, peers, network, storages.get(id), new KVStateMachine());
	}

	private void startThread(RaftNode node) {
		Thread thread = new Thread(node, "raft-node-" + node.getId());
		thread.setDaemon(true);
		threads.put(node.getId(), thread);
		thread.start();
	}

	public void start() {
		for (RaftNode node : nodes) {
			startThread(node);
		}
	}

	public void stop() {
		for (RaftNode node : nodes) {
			node.stop();
		}
		for (Thread thread : threads.values()) {
			thread.interrupt();
		}
		network.shutdown();
	}

	public List<RaftNode> getNodes() {
		return nodes;
	}

	public RaftNode getNode(int id) {
		checkId(id);
		return nodes.get(ids.indexOf(id));
	}

	public boolean isCrashed(int id) {
		return crashed.contains(id);
	}

	public void isolateNode(int id) {
		network.isolate_node(id);
	}
	public void restoreNode(int id) {
		network.remove_isolation(id);
	}

	// разделить сеть на группы, например partition(Set.of(1, 2), Set.of(3, 4, 5))
	@SafeVarargs
	public final void partition(Set<Integer>... groups) {
		network.partition(groups);
	}
	public void heal() {
		network.heal();
	}

	public void setDropProbability(double p) {
		network.setDropProbability(p);
	}
	public void setDuplicateProbability(double p) {
		network.setDuplicateProbability(p);
	}

	// падение узла: поток останавливается, всё volatile-состояние теряется,
	// остаётся только то, что лежит в его Storage
	public void crashNode(int id) throws InterruptedException {
		checkId(id);
		if (!crashed.add(id)) {
			return; // уже упал
		}
		network.unregister(id);
		RaftNode node = getNode(id);
		node.stop();
		Thread thread = threads.remove(id);
		if (thread != null) {
			thread.interrupt();
			thread.join(1000); // дожидаемся, пока старый поток точно перестанет трогать storage
		}
		System.out.println("узел " + id + " упал");
	}

	// перезапуск: новый объект узла поднимается из того же Storage
	public void restartNode(int id) {
		checkId(id);
		if (!crashed.contains(id)) {
			throw new IllegalStateException("узел " + id + " не падал");
		}
		RaftNode node = createNode(id);
		nodes.set(ids.indexOf(id), node);
		network.register(node);
		crashed.remove(id);
		startThread(node);
		System.out.println("узел " + id + " перезапущен, term = " + node.getCurrTerm() + ", записей в журнале = " + node.getLog().size());
	}

	// лидер с наибольшим термом среди живых узлов:
	// при разделении сети старый лидер в меньшинстве ещё может считать себя лидером, но его терм меньше
	public RaftNode getLeader() {
		RaftNode leader = null;
		for (RaftNode node : nodes) {
			if (crashed.contains(node.getId()) || node.getState() != NodeState.LEADER) {
				continue;
			}
			if (leader == null || node.getCurrTerm() > leader.getCurrTerm()) {
				leader = node;
			}
		}
		return leader;
	}

	// одна попытка: отправить команду текущему лидеру
	public CompletableFuture<String> submit(String command) {
		RaftNode leader = getLeader();
		if (leader == null) {
			return CompletableFuture.failedFuture(new NotLeaderException(-1));
		}
		return leader.submit(command);
	}

	// клиент с повторами: ищет лидера и повторяет команду, пока не получит ответ или не истечёт timeoutMs.
	// Команда может примениться дважды (ответ потерялся, клиент повторил),
	// поэтому повторять безопасно только идемпотентные команды: PUT, GET, DELETE
	public String execute(String command, long timeoutMs) throws InterruptedException, TimeoutException {
		long deadline = System.currentTimeMillis() + timeoutMs;
		RaftNode target = getLeader();

		while (System.currentTimeMillis() < deadline) {
			if (target == null || crashed.contains(target.getId())) {
				target = getLeader();
				if (target == null) {
					Thread.sleep(CLIENT_RETRY_PAUSE);
					continue;
				}
			}
			long remaining = deadline - System.currentTimeMillis();
			try {
				return target.submit(command).get(Math.max(1, Math.min(CLIENT_ATTEMPT_TIMEOUT, remaining)), TimeUnit.MILLISECONDS);
			} catch (ExecutionException e) {
				if (!(e.getCause() instanceof NotLeaderException notLeader)) {
					throw new IllegalStateException("ошибка при выполнении команды", e.getCause());
				}
				// узел подсказал лидера - идём к нему, иначе ищем заново
				int hint = notLeader.getLeaderHint();
				target = (hint != -1 && !crashed.contains(hint)) ? getNode(hint) : null;
				Thread.sleep(CLIENT_RETRY_PAUSE);
			} catch (TimeoutException e) {
				target = null; // лидер не успел ответить (например, он в меньшинстве) - ищем заново
			}
		}
		throw new TimeoutException("команда не выполнена за " + timeoutMs + " мс: " + command);
	}

	private void checkId(int id) {
		if (!ids.contains(id)) {
			throw new IllegalArgumentException("нет узла с id " + id);
		}
	}

}
