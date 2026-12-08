package client;

import common.Message;
import common.MessageType;
import common.Task;
import common.Task.TaskType;
import common.TaskResult;
import common.TaskStatus;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Client node that connects to the central server, submits computational tasks,
 * queries statuses, and receives execution results asynchronously.
 */
public class Client {

    public interface ClientListener {
        default void onConnected(String clientId) {}
        default void onDisconnected(String reason) {}
        default void onTaskSubmitted(Task task) {}
        default void onResultReceived(TaskResult result) {}
    }

    private final String serverHost;
    private final int serverPort;
    private final boolean printAsyncResults;

    private volatile String clientId;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private final Object writeLock = new Object();

    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final ConcurrentHashMap<String, Task> localTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TaskResult> localResults = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<TaskResult>> resultFutures = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<Message>> pendingReplies = new ConcurrentHashMap<>();

    private volatile ClientListener listener;

    public Client(String serverHost, int serverPort) {
        this(serverHost, serverPort, true);
    }

    public Client(String serverHost, int serverPort, boolean printAsyncResults) {
        this.serverHost = serverHost;
        this.serverPort = serverPort;
        this.printAsyncResults = printAsyncResults;
    }

    public void setListener(ClientListener listener) {
        this.listener = listener;
    }

    // [SOCKET] Open TCP socket to central server and register client session
    public void connect() throws IOException {
        socket = new Socket(serverHost, serverPort); // [SOCKET] Connect to server
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));   // [SOCKET] RX stream
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream())); // [SOCKET] TX stream

        Message reg = new Message(MessageType.REGISTER_CLIENT, "NEW_CLIENT");
        sendMessage(reg);

        Message ack = Message.readFrom(in);
        if (ack == null || ack.getType() != MessageType.REGISTER_SUCCESS) {
            closeQuietly();
            throw new IOException("Client registration failed");
        }
        this.clientId = ack.get("clientId");
        connected.set(true);

        Thread listenerThread = new Thread(new ResultListener(this, in), "ResultListener-" + clientId);
        listenerThread.setDaemon(true);
        listenerThread.start();

        if (listener != null) {
            listener.onConnected(clientId);
        }
    }

    public Task submitTask(TaskType type, Map<String, String> parameters)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        return submitTask(type, parameters, 0);
    }

    public Task submitTask(TaskType type, Map<String, String> parameters, int priority)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        ensureConnected();
        Task task = new Task(type, parameters);
        task.setClientId(clientId);
        task.setPriority(priority);

        localTasks.put(task.getTaskId(), task);
        resultFutures.putIfAbsent(task.getTaskId(), new CompletableFuture<>());

        String corrId = UUID.randomUUID().toString();
        CompletableFuture<Message> ackFuture = new CompletableFuture<>();
        pendingReplies.put(corrId, ackFuture);

        Message msg = new Message(MessageType.SUBMIT_TASK, clientId, corrId,
                System.currentTimeMillis(), task.toMap());
        sendMessage(msg);

        Message ack = ackFuture.get(10, TimeUnit.SECONDS);
        Task confirmed = Task.fromMap(ack.getPayload());
        localTasks.put(confirmed.getTaskId(), confirmed);
        if (listener != null) {
            listener.onTaskSubmitted(confirmed);
        }
        return confirmed;
    }

    public TaskResult awaitResult(String taskId, long timeoutMs)
            throws InterruptedException, ExecutionException, TimeoutException {
        TaskResult existing = localResults.get(taskId);
        if (existing != null) {
            return existing;
        }
        CompletableFuture<TaskResult> future = resultFutures.computeIfAbsent(taskId, k -> new CompletableFuture<>());
        return future.get(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public Message queryTaskStatus(String taskId)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        ensureConnected();
        String corrId = UUID.randomUUID().toString();
        CompletableFuture<Message> future = new CompletableFuture<>();
        pendingReplies.put(corrId, future);

        Message req = new Message(MessageType.TASK_STATUS, clientId, corrId,
                System.currentTimeMillis(), Map.of("taskId", taskId));
        sendMessage(req);
        return future.get(10, TimeUnit.SECONDS);
    }

    public Message queryTaskList()
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        ensureConnected();
        String corrId = UUID.randomUUID().toString();
        CompletableFuture<Message> future = new CompletableFuture<>();
        pendingReplies.put(corrId, future);

        Message req = new Message(MessageType.TASK_LIST, clientId, corrId,
                System.currentTimeMillis(), Map.of());
        sendMessage(req);
        return future.get(10, TimeUnit.SECONDS);
    }

    void completeCorrelatedReply(Message msg) {
        CompletableFuture<Message> future = pendingReplies.remove(msg.getCorrelationId());
        if (future != null) {
            future.complete(msg);
        }
    }

    void onResultReceived(TaskResult result) {
        localResults.put(result.getTaskId(), result);
        Task local = localTasks.get(result.getTaskId());
        if (local != null) {
            local.setStatus(result.isSuccess() ? TaskStatus.COMPLETED : TaskStatus.FAILED);
            local.setAssignedWorkerId(result.getWorkerId());
            local.setCompletedAt(result.getCompletedAt());
        }
        CompletableFuture<TaskResult> future = resultFutures.computeIfAbsent(
                result.getTaskId(), k -> new CompletableFuture<>());
        future.complete(result);

        if (listener != null) {
            listener.onResultReceived(result);
        } else if (printAsyncResults) {
            System.out.println();
            System.out.println(">>> [RESULT] Task " + result.getTaskId()
                    + " | Worker=" + result.getWorkerId()
                    + " | Time=" + result.getExecutionTimeMs() + " ms");
            System.out.println("    " + (result.isSuccess()
                    ? result.getOutput()
                    : "FAILED: " + result.getErrorMessage()));
        }
    }

    void handleDisconnect(String reason) {
        if (!connected.compareAndSet(true, false)) {
            return;
        }
        IOException err = new IOException(reason);
        pendingReplies.values().forEach(f -> f.completeExceptionally(err));
        pendingReplies.clear();
        closeQuietly();
        if (listener != null) {
            listener.onDisconnected(reason);
        }
    }

    // [SOCKET] Thread-safe write to server TCP socket
    public void sendMessage(Message msg) throws IOException {
        synchronized (writeLock) {
            if (out == null || socket == null || socket.isClosed()) {
                throw new IOException("Client is not connected");
            }
            msg.writeTo(out); // [SOCKET] Write framed JSON message
        }
    }

    private void ensureConnected() throws IOException {
        if (!connected.get()) {
            throw new IOException("Client is not connected to server");
        }
    }

    public void disconnect() {
        if (connected.get()) {
            try {
                sendMessage(new Message(MessageType.SHUTDOWN, clientId));
            } catch (IOException ignored) {
            }
        }
        handleDisconnect("Client disconnected");
    }

    // [SOCKET] Close client TCP socket
    private void closeQuietly() {
        try {
            if (socket != null && !socket.isClosed()) {
                socket.close(); // [SOCKET] Close socket
            }
        } catch (IOException ignored) {
        }
    }

    public boolean isConnected() {
        return connected.get();
    }

    public String getClientId() {
        return clientId;
    }

    public List<Task> getLocalTasks() {
        return new ArrayList<>(localTasks.values());
    }

    public TaskResult getLocalResult(String taskId) {
        return localResults.get(taskId);
    }

    public static void main(String[] args) {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;

        Client client = new Client(host, port);
        Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));
        try {
            client.connect();
            System.out.println("Connected to server at " + host + ":" + port
                    + " as " + client.getClientId());
            new TaskSubmission(client).runMenu();
        } catch (IOException e) {
            System.err.println("Client could not connect to " + host + ":" + port + " - " + e.getMessage());
        }
    }
}
