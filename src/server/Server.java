package server;

import common.Message;
import common.MessageType;
import common.WorkerStatus;
import server.LoadBalancer.Algorithm;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Central TCP server accepting concurrent client and worker connections,
 * coordinating task scheduling, health monitoring, fault recovery, and metrics.
 */
public class Server {

    public interface ServerListener {
        default void onLog(String message) {
        }

        default void onStateChanged() {
        }
    }

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final int port;
    private final long heartbeatIntervalMs;
    private final WorkerManager workerManager;
    private final TaskManager taskManager;
    private final LoadBalancer loadBalancer;
    private final PerformanceMonitor performanceMonitor;
    private final TaskScheduler taskScheduler;
    private final ResultManager resultManager;
    private final HeartbeatMonitor heartbeatMonitor;

    private final ConcurrentHashMap<String, ClientHandler> clients = new ConcurrentHashMap<>();
    private final AtomicInteger clientIdSeq = new AtomicInteger(0);
    private final ExecutorService connectionPool = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r);
        t.setDaemon(true);
        return t;
    });

    private ServerSocket serverSocket;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile ServerListener listener;
    private PrintWriter logFileWriter;

    public Server(int port) {
        this(port, Algorithm.ROUND_ROBIN, 10_000L, 3_000L);
    }

    public Server(int port, Algorithm initialAlgorithm, long heartbeatTimeoutMs, long heartbeatIntervalMs) {
        this.port = port;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.workerManager = new WorkerManager();
        this.taskManager = new TaskManager();
        this.loadBalancer = new LoadBalancer(initialAlgorithm);
        this.performanceMonitor = new PerformanceMonitor();
        this.taskScheduler = new TaskScheduler(this, taskManager, workerManager, loadBalancer, performanceMonitor);
        this.resultManager = new ResultManager(this, taskManager, workerManager, performanceMonitor, taskScheduler);
        this.heartbeatMonitor = new HeartbeatMonitor(this, workerManager, heartbeatTimeoutMs);
        initLogFile();
    }

    private void initLogFile() {
        try {
            Path logsDir = Path.of("logs");
            Files.createDirectories(logsDir);
            logFileWriter = new PrintWriter(new FileWriter(logsDir.resolve("server.log").toFile(), true), true);
        } catch (IOException ignored) {
        }
    }

    public void setListener(ServerListener listener) {
        this.listener = listener;
    }

    /**
     * Binds the server socket and starts scheduler and heartbeat monitor threads.
     */
    // [SOCKET] Bind ServerSocket and start accepting TCP connections
    public void startAcceptingAsync() throws IOException {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        serverSocket = new ServerSocket(port); // [SOCKET] Listen on TCP port
        taskScheduler.start();
        heartbeatMonitor.start();

        String localIp = InetAddress.getLocalHost().getHostAddress();
        log("Central Server listening on port " + getActualPort() + " (LAN IP: " + localIp
                + ", algorithm=" + loadBalancer.getAlgorithm().getDisplayName() + ")");

        Thread acceptThread = new Thread(this::acceptLoop, "ServerAccept-" + getActualPort());
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    // [SOCKET] Accept incoming client/worker TCP connections
    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket socket = serverSocket.accept(); // [SOCKET] Block until TCP peer connects
                connectionPool.submit(() -> routeConnection(socket));
            } catch (IOException e) {
                if (running.get()) {
                    log("Error accepting connection: " + e.getMessage());
                }
            }
        }
    }

    // [SOCKET] Perform initial TCP handshake and route socket to WorkerHandler or
    // ClientHandler
    private void routeConnection(Socket socket) {
        try {
            socket.setSoTimeout(15_000); // [SOCKET] 15s handshake timeout
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream())); // [SOCKET] RX
                                                                                                        // stream
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream())); // [SOCKET]
                                                                                                             // TX
                                                                                                             // stream

            Message first = Message.readFrom(in); // [SOCKET] Read initial registration frame
            if (first == null) {
                socket.close(); // [SOCKET] Close on premature EOF
                return;
            }
            socket.setSoTimeout(0); // [SOCKET] Clear timeout for persistent connection

            if (first.getType() == MessageType.REGISTER_WORKER) {
                WorkerHandler handler = new WorkerHandler(this, socket, in, out, first);
                handler.run();
            } else {
                String clientId = "CLIENT-" + clientIdSeq.incrementAndGet();
                ClientHandler handler = new ClientHandler(this, socket, in, out, clientId, first);
                handler.run();
            }
        } catch (IOException e) {
            log("Handshake failed from " + socket.getRemoteSocketAddress() + ": " + e.getMessage());
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    public void handleWorkerDisconnect(String workerId, WorkerStatus offlineStatus) {
        WorkerManager.WorkerInfo info = workerManager.getWorker(workerId);
        if (info == null || !info.isAlive()) {
            return;
        }
        List<String> orphanedTasks = workerManager.markWorkerOffline(workerId, offlineStatus);
        log("Worker " + workerId + " marked " + offlineStatus
                + (orphanedTasks.isEmpty() ? "" : "; recovering " + orphanedTasks.size() + " task(s)"));
        int requeued = 0;
        for (String taskId : orphanedTasks) {
            if (taskManager.requeueUnfinishedTask(taskId)) {
                requeued++;
                performanceMonitor.recordTaskReassigned();
                log("Re-queued unfinished task " + taskId + " from failed worker " + workerId);
            }
        }
        if (requeued > 0) {
            taskScheduler.signalWorkerAvailable();
        }
        notifyStateChanged();
    }

    public void registerClient(String clientId, ClientHandler handler) {
        clients.put(clientId, handler);
    }

    public void unregisterClient(String clientId) {
        clients.remove(clientId);
        log("Client disconnected: " + clientId);
        notifyStateChanged();
    }

    public ClientHandler getClient(String clientId) {
        return clients.get(clientId);
    }

    public Collection<ClientHandler> getConnectedClients() {
        return clients.values();
    }

    public void setSchedulingAlgorithm(Algorithm algorithm) {
        loadBalancer.setAlgorithm(algorithm);
        log("Scheduling algorithm switched to " + algorithm.getDisplayName());
        notifyStateChanged();
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log("Shutting down Central Server...");
        heartbeatMonitor.stop();
        taskScheduler.stop();

        for (WorkerManager.WorkerInfo w : workerManager.getAllWorkers()) {
            if (w.isAlive()) {
                w.getHandler().sendSafe(new Message(MessageType.SHUTDOWN, "SERVER"));
            }
            w.getHandler().closeQuietly();
        }
        for (ClientHandler c : clients.values()) {
            c.sendSafe(new Message(MessageType.SHUTDOWN, "SERVER"));
            c.closeQuietly();
        }
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close(); // [SOCKET] Close listening ServerSocket
            }
        } catch (IOException ignored) {
        }
        connectionPool.shutdownNow();
        if (logFileWriter != null) {
            logFileWriter.close();
        }
    }

    public synchronized void log(String message) {
        String entry = "[" + LocalTime.now().format(TIME_FMT) + "] [SERVER] " + message;
        if (logFileWriter != null) {
            logFileWriter.println(entry);
        }
        if (listener != null) {
            listener.onLog(entry);
        } else {
            System.out.println(entry);
        }
    }

    public void notifyStateChanged() {
        if (listener != null) {
            listener.onStateChanged();
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    public int getActualPort() {
        return serverSocket != null ? serverSocket.getLocalPort() : port;
    }

    public long getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public WorkerManager getWorkerManager() {
        return workerManager;
    }

    public TaskManager getTaskManager() {
        return taskManager;
    }

    public LoadBalancer getLoadBalancer() {
        return loadBalancer;
    }

    public PerformanceMonitor getPerformanceMonitor() {
        return performanceMonitor;
    }

    public TaskScheduler getTaskScheduler() {
        return taskScheduler;
    }

    public ResultManager getResultManager() {
        return resultManager;
    }

    public HeartbeatMonitor getHeartbeatMonitor() {
        return heartbeatMonitor;
    }

    public static void main(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        Algorithm algo = args.length > 1 ? Algorithm.fromString(args[1]) : Algorithm.ROUND_ROBIN;
        long timeoutMs = args.length > 2 ? Long.parseLong(args[2]) : 10_000L;

        Server server = new Server(port, algo, timeoutMs, 3_000L);
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
        try {
            server.startAcceptingAsync();
            runConsoleLoop(server);
        } catch (IOException e) {
            System.err.println("Failed to start server on port " + port + ": " + e.getMessage());
        }
    }

    private static void runConsoleLoop(Server server) {
        System.out.println(
                "Server console ready. Commands: workers, tasks, algo <rr|ll|prio>, report, snapshot, compare, shutdown");
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        try {
            String line;
            while (server.isRunning() && (line = reader.readLine()) != null) {
                String cmd = line.trim();
                if (cmd.isEmpty()) {
                    continue;
                }
                if (cmd.equalsIgnoreCase("workers") || cmd.equalsIgnoreCase("status")) {
                    System.out.println(server.getWorkerManager().formatWorkerMonitor(
                            server.getLoadBalancer().getAlgorithm()));
                } else if (cmd.equalsIgnoreCase("tasks")) {
                    var tasks = server.getTaskManager().getAllTasks();
                    System.out.println("Total tasks: " + tasks.size()
                            + ", Pending: " + server.getTaskManager().getPendingCount());
                    for (var t : tasks) {
                        System.out.println("  " + t);
                    }
                } else if (cmd.toLowerCase().startsWith("algo ")) {
                    String arg = cmd.substring(5).trim();
                    server.setSchedulingAlgorithm(Algorithm.fromString(arg));
                } else if (cmd.equalsIgnoreCase("report")) {
                    System.out.println(server.getPerformanceMonitor().formatPerformanceReport(
                            server.getWorkerManager().getAllWorkers(),
                            server.getLoadBalancer().getAlgorithm()));
                } else if (cmd.equalsIgnoreCase("snapshot")) {
                    var snap = server.getPerformanceMonitor().captureAndResetWorkload(
                            server.getLoadBalancer().getAlgorithm().getDisplayName(),
                            server.getWorkerManager().getAllWorkers());
                    System.out.println("Captured snapshot for " + snap.getAlgorithmName()
                            + " (" + snap.getCompletedTasks() + " completed). Counters reset.");
                } else if (cmd.equalsIgnoreCase("compare")) {
                    System.out.println(server.getPerformanceMonitor().formatComparisonReport());
                } else if (cmd.equalsIgnoreCase("shutdown") || cmd.equalsIgnoreCase("exit")) {
                    server.stop();
                    break;
                } else if (cmd.equalsIgnoreCase("help")) {
                    System.out.println(
                            "Commands: workers, tasks, algo <rr|ll|prio>, report, snapshot, compare, shutdown");
                } else {
                    System.out.println("Unknown command. Type 'help' for commands.");
                }
            }
            // If stdin hits EOF (e.g. non-interactive process), keep server running until
            // stopped.
            while (server.isRunning()) {
                Thread.sleep(500);
            }
        } catch (IOException | InterruptedException ignored) {
        }
    }
}
