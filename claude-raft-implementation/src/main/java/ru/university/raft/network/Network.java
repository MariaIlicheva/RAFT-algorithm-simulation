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

// Имитирует сеть между узлами: доставляет сообщения асинхронно со случайной
// задержкой (как будто это реальный обмен пакетами), умеет "рвать" связь с
// отдельным узлом, чтобы смотреть на переизбрание лидера при отказе.
public class Network {

    private static final int MIN_DELAY_MS = 5;
    private static final int MAX_DELAY_MS = 50;

    private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(Math.max(2, Runtime.getRuntime().availableProcessors()));

    public void register(RaftNode node) {
        nodes.put(node.getId(), node);
    }

    public void send(int toId, Message message) {
        int fromId = message.senderId();
        if (isolated.contains(fromId) || isolated.contains(toId)) {
            return; // сообщение теряется, будто узел отключён от сети
        }
        RaftNode target = nodes.get(toId);
        if (target == null) {
            return;
        }
        long delay = ThreadLocalRandom.current().nextLong(MIN_DELAY_MS, MAX_DELAY_MS + 1);
        scheduler.schedule(() -> target.receive(message), delay, TimeUnit.MILLISECONDS);
    }

    public void isolate(int nodeId) {
        isolated.add(nodeId);
    }

    public void restore(int nodeId) {
        isolated.remove(nodeId);
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }
}
