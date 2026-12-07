package ru.university.raft.message;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

// Команда от клиента. Приходит не по сети между узлами, а кладётся прямо в inbox узла,
// чтобы её обрабатывал поток самого узла (так всё состояние узла меняет только один поток).
// result завершится, когда команда будет закоммичена и применена к машине состояний,
// или с NotLeaderException, если узел не лидер (или перестал им быть).
public record ClientRequest(String command, CompletableFuture<String> result) implements Message {

	public ClientRequest {
		Objects.requireNonNull(command, "command");
		Objects.requireNonNull(result, "result");
	}

	@Override
	public long term() {
		return 0; // у клиента нет терма, 0 никогда не больше терма узла
	}

	@Override
	public int senderId() {
		return -1; // клиент не узел кластера
	}
}
