package worker;

import common.Message;
import common.MessageType;
import common.Task;
import common.TaskResult;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Worker node that connects to the central server, registers itself, sends periodic
 * heartbeats, and executes assigned computational tasks concurrently.
 */
public class Worker {

    public interface WorkerListener {
        default void onConnected(String workerId) {}
        default void onDisconnected(String reason) {}
        default void onTaskStarted(Task task) {}
        default void onTaskFinished(Task task, TaskResult result) {}
        default void onHeartbeatSent(long timestamp) {}
        default void onLog(String message) {}
    }

    private final String serverHost;
    private final int serverPort;
    private final String workerName;
    private final int maxConcurrentTasks;
    private volatile long heartbeatIntervalMs;

    private volatile String workerId;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private final Object writeLock = new Object();

    private final TaskExecutor taskExecutor = new TaskExecutor();
    private ExecutorService taskPool;
    private HeartbeatSender heartbeatSender;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeTaskCount = new AtomicInteger(0);
    private final AtomicInteger completedTaskCount = new AtomicInteger(0);
    private volatile WorkerListener listener;

    public Worker(String serverHost, int serverPort, String workerName, int maxConcurrentTasks) {
        this(serverHost, serverPort, workerName, maxConcurrentTasks, 3000L);
    }

    public Worker(String serverHost, int serverPort, String workerName,
                  int maxConcurrentTasks, long heartbeatIntervalMs) {
        this.serverHost = serverHost;
        this.serverPort = serverPort;
        this.workerName = workerName != null && !workerName.isBlank() ? workerName : "worker";
        this.maxConcurrentTasks = Math.max(1, maxConcurrentTasks);
        this.heartbeatIntervalMs = Math.max(200L, heartbeatIntervalMs);
    }

    public void setListener(WorkerListener listener) {
        this.listener = listener;
    }

    /**
     * Connects to the server, completes registration, and starts background heartbeat.
     */
    // [SOCKET] Open TCP socket to central server and complete worker registration
    public void connect() throws IOException {
        socket = new Socket(serverHost, serverPort); // [SOCKET] Connect to server
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));   // [SOCKET] RX stream
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream())); // [SOCKET] TX stream

        Message regMsg = new Message(MessageType.REGISTER_WORKER, workerName);
        regMsg.put("workerName", workerName);
        regMsg.put("maxConcurrentTasks", String.valueOf(maxConcurrentTasks));
        sendMessage(regMsg);

        Message response = Message.readFrom(in);
        if (response == null || response.getType() != MessageType.REGISTER_SUCCESS) {
            closeQuietly();
            throw new IOException("Worker registration rejected: "
                    + (response != null ? response.get("message") : "EOF"));
        }

        this.workerId = response.get("workerId");
        String hbStr = response.get("heartbeatIntervalMs");
        if (hbStr != null && !hbStr.isEmpty()) {
            this.heartbeatIntervalMs = Math.max(200L, Long.parseLong(hbStr));
        }

        this.taskPool = Executors.newFixedThreadPool(maxConcurrentTasks, r -> {
            Thread t = new Thread(r, "WorkerExec-" + workerId);
            t.setDaemon(true);
            return t;
        });

        running.set(true);
        heartbeatSender = new HeartbeatSender(this, heartbeatIntervalMs);
        heartbeatSender.start();

        log("Registered as " + workerId + " (capacity=" + maxConcurrentTasks
                + ", heartbeat=" + heartbeatIntervalMs + "ms)");
        if (listener != null) {
            listener.onConnected(workerId);
        }
    }

    /**
     * Runs the blocking message receive loop until disconnected or stopped.
     */
    // [SOCKET] Receive loop reading task assignments and acks from server socket
    public void runLoop() {
        String disconnectReason = "Disconnected from server";
        try {
            while (running.get()) {
                Message msg = Message.readFrom(in); // [SOCKET] Blocking read from server stream
                if (msg == null) {
                    disconnectReason = "Server closed connection";
                    break;
                }
                handleServerMessage(msg);
            }
        } catch (IOException e) {
            if (running.get()) {
                disconnectReason = "Connection error: " + e.getMessage();
            } else {
                disconnectReason = "Worker stopped";
            }
        } finally {
            stop();
            if (listener != null) {
                listener.onDisconnected(disconnectReason);
            }
        }
    }

    /**
     * Connects and starts the receive loop on a background daemon thread.
     */
    public Thread startAsync() throws IOException {
        connect();
        Thread t = new Thread(this::runLoop, "WorkerLoop-" + workerId);
        t.setDaemon(true);
        t.start();
        return t;
    }

    private void handleServerMessage(Message msg) {
        switch (msg.getType()) {
            case TASK_ASSIGNED -> {
                Task task = Task.fromMap(msg.getPayload());
                log("Received task " + task.getTaskId() + " (" + task.getTaskType() + ")");
                activeTaskCount.incrementAndGet();
                if (listener != null) {
                    listener.onTaskStarted(task);
                }
                taskPool.submit(() -> processTask(task));
            }
            case HEARTBEAT_ACK -> {
                // Server acknowledged heartbeat
            }
            case SHUTDOWN -> {
                log("Server requested shutdown");
                stop();
            }
            default -> log("Ignored message type: " + msg.getType());
        }
    }

    private void processTask(Task task) {
        try {
            Message processingMsg = new Message(MessageType.TASK_PROCESSING, workerId);
            processingMsg.put("taskId", task.getTaskId());
            sendMessage(processingMsg);

            TaskResult result = taskExecutor.execute(task, workerId);
            completedTaskCount.incrementAndGet();

            MessageType resultType = result.isSuccess() ? MessageType.TASK_COMPLETED : MessageType.TASK_FAILED;
            Message resultMsg = new Message(resultType, workerId, result.toMap());
            sendMessage(resultMsg);

            log("Finished task " + task.getTaskId() + " -> "
                    + (result.isSuccess() ? "COMPLETED" : "FAILED: " + result.getErrorMessage())
                    + " (" + result.getExecutionTimeMs() + " ms)");
            if (listener != null) {
                listener.onTaskFinished(task, result);
            }
        } catch (IOException e) {
            log("Failed to send result for task " + task.getTaskId() + ": " + e.getMessage());
        } finally {
            activeTaskCount.decrementAndGet();
        }
    }

    // [SOCKET] Thread-safe write to server TCP socket
    public void sendMessage(Message msg) throws IOException {
        synchronized (writeLock) {
            if (out == null || socket == null || socket.isClosed()) {
                throw new IOException("Worker socket is closed");
            }
            msg.writeTo(out); // [SOCKET] Write framed JSON message
        }
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            closeQuietly();
            return;
        }
        if (heartbeatSender != null) {
            heartbeatSender.stop();
        }
        if (taskPool != null) {
            taskPool.shutdownNow();
        }
        closeQuietly();
        log("Worker " + workerId + " stopped");
    }

    /**
     * Simulates an abrupt crash by closing the socket without clean shutdown signaling.
     */
    public void simulateCrash() {
        running.set(false);
        if (heartbeatSender != null) {
            heartbeatSender.stop();
        }
        if (taskPool != null) {
            taskPool.shutdownNow();
        }
        closeQuietly();
    }

    /**
     * Stops only the heartbeat sender (simulating a hung/unresponsive node) for timeout tests.
     */
    public void stopHeartbeatForTest() {
        if (heartbeatSender != null) {
            heartbeatSender.stop();
        }
    }

    // [SOCKET] Close worker TCP socket
    private void closeQuietly() {
        try {
            if (socket != null && !socket.isClosed()) {
                socket.close(); // [SOCKET] Close socket
            }
        } catch (IOException ignored) {
        }
    }

    void notifyHeartbeatSent(long ts) {
        if (listener != null) {
            listener.onHeartbeatSent(ts);
        }
    }

    private void log(String text) {
        String formatted = "[" + (workerId != null ? workerId : workerName) + "] " + text;
        if (listener != null) {
            listener.onLog(formatted);
        } else {
            System.out.println(formatted);
        }
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getWorkerName() {
        return workerName;
    }

    public int getMaxConcurrentTasks() {
        return maxConcurrentTasks;
    }

    public int getActiveTaskCount() {
        return activeTaskCount.get();
    }

    public int getCompletedTaskCount() {
        return completedTaskCount.get();
    }

    public boolean isRunning() {
        return running.get();
    }

    public static void main(String[] args) {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;
        String name = args.length > 2 ? args[2] : "worker-" + (int) (Math.random() * 1000);
        int capacity = args.length > 3 ? Integer.parseInt(args[3]) : 2;

        Worker worker = new Worker(host, port, name, capacity);
        Runtime.getRuntime().addShutdownHook(new Thread(worker::stop));
        try {
            worker.connect();
            worker.runLoop();
        } catch (IOException e) {
            System.err.println("Worker failed to connect to " + host + ":" + port + " - " + e.getMessage());
        }
    }
}
