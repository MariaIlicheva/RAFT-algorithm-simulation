 package ru.university.raft.network;

import ru.university.raft.message.Message;
import ru.university.raft.node.RaftNode;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

 public class Network {
	// границы случайной задержки доставки сообщения
	// общие для всех узлов контсанты
	private static final int MIN_DELAY = 5;
	private static final int MAX_DELAY = 50;

	// реестр всех узлов кластера, id узла и ссылка на него
	private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();

	//множество id всех узлов которые не в сети, имитация разрыва связи
	private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();

	//стандартный инструмент для запуска задач через какое-то время или периодически, из пула заранее созданных потоков
	private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(Math.max(2, Runtime.getRuntime().availableProcessors()));


	public void register(RaftNode node) { 
		//вызывается один раз для каждого узла при создании кластера
		nodes.put(node.getId(), node);
	}
	public void isolate_node(int id) {
		isolated.add(id);
	}
	public void remove_isolation(int id) {
		isolated.remove(id);
	}

	public void shutdown() {
		//остановка сети
		//принудительно останавливает пул потоков и отменяет все ещё не выполненные отложенные доставки
		scheduler.shutdownNow();
	}

	public void send(int receiverId, Message message) {
		if (isolated.contains(message.senderId()) || isolated.contains(receiverId)) {
			return;
		}
		RaftNode target = nodes.get(receiverId);
		if (target == null) {
			return;
		}

		long delay = ThreadLocalRandom.current().nextLong(MIN_DELAY, MAX_DELAY + 1);
    	scheduler.schedule(() -> target.receive(message), delay, TimeUnit.MILLISECONDS);
	}



 }
