package ru.university.raft.state_logic;

import java.util.HashMap;
import java.util.Map;

public class KVStateMachine implements StateMachine {
	Map <String,String> data = new HashMap<>();

	@Override
	public byte[] apply(byte[] command) {
		return null;
	}

	@Override
	public byte[] takeSnapshot() {
		return null;
	}

	@Override
	public void restoreFromSnapshot(byte[] snapshot) {
		return;
	}

}
