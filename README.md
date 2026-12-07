# Raft Simulation

![CI](https://github.com/MariaIlicheva/RAFT-algorithm-simulation/actions/workflows/ci.yml/badge.svg)
![Java](https://img.shields.io/badge/Java-21-orange)
![Maven](https://img.shields.io/badge/build-Maven-blue)

Многопоточная симуляция алгоритма консенсуса **Raft** для выбора лидера и репликации лога в распределённой системе.
Каждый узел кластера работает в отдельном потоке и общается с остальными только через сообщения, которые проходят через симулируемую сеть со случайными задержками.

## Возможности

- **Выбор лидера:** рандомизированный таймаут выборов (150–300 мс), голосование `RequestVote`, победа при большинстве голосов
- **Проверка актуальности лога:** узел отдаёт голос только кандидату, чей лог не отстаёт от его собственного
- **Heartbeat'ы:** лидер рассылает пустые `AppendEntries` каждые 50 мс
- **Репликация лога:** проверка согласованности по `prevLogIndex` / `prevLogTerm`, обрезка конфликтующих записей у follower'а, откат индекса лидером при отказе
- **Термы:** любой узел, увидевший больший терм, становится follower'ом; сообщения с устаревшим термом отбрасываются
- **Симуляция сети:** случайная задержка доставки 5–50 мс, изоляция отдельного узла и его возвращение в сеть

## Архитектура

```
src/main/java/ru/university/raft/
├── cluster/       Cluster: создание, запуск и остановка кластера, изоляция узлов
├── network/       Network: доставка сообщений с задержками и изоляцией
├── node/          RaftNode (логика узла), NodeState (FOLLOWER / CANDIDATE / LEADER), LogRec (запись лога)
├── message/       RequestVote, AppendEntries и ответы на них
└── state_logic/   StateMachine и KVStateMachine (интерфейс машины состояний)
```

Каждый `RaftNode` реализует `Runnable` и в цикле ждёт сообщения из своей входящей очереди.
Если сообщение не пришло за отведённое время, лидер отправляет heartbeat, а остальные узлы начинают выборы.
`Network` откладывает доставку через `ScheduledExecutorService`.

## Требования

- JDK 21
- Maven 3.9+

## Запуск

Собрать проект и прогнать тесты:

```bash
mvn verify
```

Пример использования кластера в своём коде:

```java
Cluster cluster = new Cluster(5);   // узлы получают id от 1 до 5
cluster.start();

Thread.sleep(1000);                 // ждём, пока выберется лидер
RaftNode leader = cluster.getLeader();

// id узла = его позиция в списке + 1
int leaderId = cluster.getNodes().indexOf(leader) + 1;
cluster.isolateNode(leaderId);      // отрезаем лидера от сети

Thread.sleep(1000);                 // оставшиеся узлы выбирают нового лидера
System.out.println(cluster.getLeader() != leader);

cluster.restoreNode(leaderId);
cluster.stop();
```

## Тесты

| Тест | Что проверяет |
|---|---|
| `clusterReElectsLeaderAfterIsolation` | В кластере из 13 узлов после изоляции лидера за 3 секунды выбирается другой лидер с бо́льшим термом |

## Планы

- [ ] Продвижение `commitIndex` лидера по большинству `matchIndex`
- [ ] Применение закоммиченных записей к машине состояний (`lastApplied`)
- [ ] Реализация `KVStateMachine` (команды `put` / `get`)
- [ ] Клиентский API для отправки команд в кластер
- [ ] Падение и перезапуск узлов, разделение сети на группы
- [ ] Снапшоты лога
- [ ] Демо-сценарий в `App.main` с выводом событий в консоль

## Литература

- Diego Ongaro, John Ousterhout. [In Search of an Understandable Consensus Algorithm (Extended Version)](https://raft.github.io/raft.pdf)
- [raft.github.io](https://raft.github.io/): визуализация и материалы по Raft