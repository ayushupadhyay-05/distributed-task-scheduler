# Distributed Task Scheduling and Load Balancing System

A multithreaded TCP socket-based distributed task scheduling and load-balancing system implemented in pure Java (JDK 21), featuring a centralized coordinator server, concurrent worker nodes, multiple clients, heartbeat failure detection, automatic task reallocation, duplicate-result suppression, performance benchmarking, and an optional Swing GUI.

## Architecture

- **Central Server (`src/server/`)**: Accepts concurrent client and worker TCP connections over a length-prefixed JSON protocol, queues tasks in a thread-safe `PriorityBlockingQueue`, schedules tasks using Round Robin, Least Loaded, or Priority scheduling, monitors worker health via heartbeats, recovers unfinished tasks when workers fail, and aggregates performance metrics.
- **Worker Nodes (`src/worker/`, `src/tasks/`)**: Register with the central server with configurable concurrent capacity, send periodic heartbeats, and execute computational tasks (`PrimeNumberTask`, `FactorialTask`, `SortingTask`, `MatrixMultiplicationTask`, `WordCountTask`) using a worker thread pool.
- **Clients (`src/client/`)**: Connect to the server, submit computational tasks, query task statuses, view submitted task history, and receive asynchronous result notifications.
- **Swing GUI (`src/gui/`)**: Optional graphical Server Dashboard, Client UI, Worker Monitor, and Launcher.

## Project Structure

```text
cn/
├── src/
│   ├── common/          # Protocol messages (length-prefixed JSON), Task, TaskResult, enums
│   ├── tasks/           # 5 computational task implementations
│   ├── server/          # Server, handlers, managers, scheduler, load balancer, monitor
│   ├── worker/          # Worker node, TaskExecutor, HeartbeatSender
│   ├── client/          # Client connection, TaskSubmission CLI, ResultListener
│   ├── gui/             # Optional Java Swing dashboards
│   └── Main.java        # Unified launcher (server, worker, client, gui, benchmark)
├── test/                # Automated unit & integration tests
└── logs/                # Server runtime logs
```

## Build & Run

Compile all Java source files:

```powershell
javac -d out (Get-ChildItem -Recurse -Filter *.java src | ForEach-Object FullName)
```

### 1. Start the Central Server

```powershell
java -cp out Main server 9090 round_robin
```

Server console commands: `workers`, `tasks`, `algo <rr|ll|prio>`, `report`, `snapshot`, `compare`, `shutdown`.

### 2. Start One or More Workers (in separate terminals or LAN machines)

```powershell
java -cp out Main worker localhost 9090 worker-1 2
java -cp out Main worker localhost 9090 worker-2 2
```

### 3. Start One or More Clients

```powershell
java -cp out Main client localhost 9090
```

### 4. Run Automated Scheduling Comparison Benchmark

```powershell
java -cp out Main benchmark 18
```

### 5. Launch Optional Swing GUI

```powershell
java -cp out Main gui
```

## Run Automated Tests

```powershell
javac -d out (Get-ChildItem -Recurse -Filter *.java src,test | ForEach-Object FullName)
java -cp out TestSuite
```
