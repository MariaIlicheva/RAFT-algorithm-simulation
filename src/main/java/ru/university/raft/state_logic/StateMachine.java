package ru.university.raft.state_logic;

public interface StateMachine {
    byte[] apply(byte[] command); //применяет закоммиченную команду и возвращает результат
    byte[] takeSnapshot();
    void restoreFromSnapshot(byte[] snapshot);
	
}
