package ru.university.raft.state_logic;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

// Простое key-value хранилище поверх Raft.
// Команды (текстом, регистр операции не важен):
//   PUT <key> <value>   -> "OK"            (значение может содержать пробелы)
//   GET <key>           -> значение или null, если ключа нет
//   DELETE <key>        -> "OK"
// На некорректную команду возвращается строка, начинающаяся с "ERROR".
// Важно: apply должен быть детерминированным, иначе на разных узлах получатся разные состояния.
public class KVStateMachine implements StateMachine {
	private final Map<String, String> data = new HashMap<>();

	@Override
	public byte[] apply(byte[] command) {
		String text = new String(command, StandardCharsets.UTF_8).trim();
		String[] parts = text.split("\\s+", 3); // операция, ключ, всё остальное - значение
		String op = parts[0].toUpperCase();

		String result = switch (op) {
			case "PUT" -> {
				if (parts.length < 3) {
					yield "ERROR: формат PUT <key> <value>";
				}
				data.put(parts[1], parts[2]);
				yield "OK";
			}
			case "GET" -> {
				if (parts.length != 2) {
					yield "ERROR: формат GET <key>";
				}
				yield data.get(parts[1]);
			}
			case "DELETE" -> {
				if (parts.length != 2) {
					yield "ERROR: формат DELETE <key>";
				}
				data.remove(parts[1]);
				yield "OK";
			}
			default -> "ERROR: неизвестная команда " + op;
		};
		return result == null ? null : result.getBytes(StandardCharsets.UTF_8);
	}

	@Override
	public byte[] takeSnapshot() {
		return null; // снапшоты пока не реализованы
	}

	@Override
	public void restoreFromSnapshot(byte[] snapshot) {
		// снапшоты пока не реализованы
	}

}
