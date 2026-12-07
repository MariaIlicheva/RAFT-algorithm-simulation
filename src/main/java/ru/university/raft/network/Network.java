package ru.university.raft.network;

import ru.university.raft.message.Message;
import ru.university.raft.node.RaftNode;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class Network {
	// границы случайной задержки доставки сообщения
	// общие для всех узлов контсанты
	private static final int MIN_DELAY = 5;
	private static final int MAX_DELAY = 50;

	// реестр всех узлов кластера, id узла и ссылка на него
	// упавший узел удаляется из реестра, перезапущенный регистрируется заново
	private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();

	//множество id всех узлов которые не в сети, имитация разрыва связи
	private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();

	// разделение сети: id узла -> номер группы; узлы общаются только внутри своей группы
	// пустая карта = сеть не разделена
	private volatile Map<Integer, Integer> groupOf = Map.of();

	// вероятность потерять сообщение и вероятность доставить его дважды
	private volatile double dropProbability = 0.0;
	private volatile double duplicateProbability = 0.0;

	//стандартный инструмент для запуска задач через какое-то время или периодически, из пула заранее созданных потоков
	private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(Math.max(2, Runtime.getRuntime().availableProcessors()));


	public void register(RaftNode node) {
		//вызывается для каждого узла при создании кластера и при перезапуске узла
		nodes.put(node.getId(), node);
	}
	public void unregister(int id) {
		// узел упал: сообщения для него больше никуда не доставляются
		nodes.remove(id);
	}
	public void isolate_node(int id) {
		isolated.add(id);
	}
	public void remove_isolation(int id) {
		isolated.remove(id);
	}

	// разделить сеть на группы, например partition(Set.of(1, 2), Set.of(3, 4, 5))
	// узел, не попавший ни в одну группу, оказывается отрезан от всех
	@SafeVarargs
	public final void partition(Set<Integer>... groups) {
		Map<Integer, Integer> newGroups = new HashMap<>();
		for (int g = 0; g < groups.length; ++g) {
			for (int nodeId : groups[g]) {
				if (newGroups.put(nodeId, g) != null) {
					throw new IllegalArgumentException("узел " + nodeId + " указан в двух группах");
				}
			}
		}
		groupOf = Map.copyOf(newGroups);
	}
	// убрать разделение сети
	public void heal() {
		groupOf = Map.of();
	}

	public void setDropProbability(double p) {
		checkProbability(p);
		dropProbability = p;
	}
	public void setDuplicateProbability(double p) {
		checkProbability(p);
		duplicateProbability = p;
	}
	private static void checkProbability(double p) {
		if (p < 0.0 || p > 1.0) {
			throw new IllegalArgumentException("вероятность должна быть от 0 до 1: " + p);
		}
	}

	public void shutdown() {
		//остановка сети
		//принудительно останавливает пул потоков и отменяет все ещё не выполненные отложенные доставки
		scheduler.shutdownNow();
	}

	private boolean canCommunicate(int from, int to) {
		if (isolated.contains(from) || isolated.contains(to)) {
			return false;
		}
		Map<Integer, Integer> groups = groupOf;
		if (groups.isEmpty()) {
			return true;
		}
		Integer fromGroup = groups.get(from);
		return fromGroup != null && fromGroup.equals(groups.get(to));
	}

	public void send(int receiverId, Message message) {
		if (!canCommunicate(message.senderId(), receiverId)) {
			return;
		}
		RaftNode target = nodes.get(receiverId);
		if (target == null) {
			return;
		}
		ThreadLocalRandom random = ThreadLocalRandom.current();
		if (random.nextDouble() < dropProbability) {
			return; // сообщение потерялось
		}
		deliverLater(target, message);
		if (random.nextDouble() < duplicateProbability) {
			deliverLater(target, message); // дубль придёт со своей случайной задержкой
		}
	}

	private void deliverLater(RaftNode target, Message message) {
		long delay = ThreadLocalRandom.current().nextLong(MIN_DELAY, MAX_DELAY + 1);
		try {
			scheduler.schedule(() -> target.receive(message), delay, TimeUnit.MILLISECONDS);
		} catch (RejectedExecutionException e) {
			// сеть уже остановлена, сообщение просто теряется
		}
	}

}
