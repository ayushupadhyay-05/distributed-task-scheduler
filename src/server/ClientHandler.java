package server;

import common.Message;
import common.MessageType;
import common.Task;
import common.TaskResult;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;

/**
 * Handles the dedicated TCP socket connection for a single client.
 */
public class ClientHandler implements Runnable {

    private final Server server;
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final Object writeLock = new Object();
    private final String clientId;
    private volatile boolean active = true;

    public ClientHandler(Server server, Socket socket, DataInputStream in, DataOutputStream out,
                         String clientId, Message initialMsg) throws IOException {
        this.server = server;
        this.socket = socket;
        this.in = in;
        this.out = out;
        this.clientId = clientId;

        server.registerClient(clientId, this);
        server.log("Client connected: " + clientId + " (" + socket.getInetAddress().getHostAddress() + ")");

        if (initialMsg.getType() == MessageType.REGISTER_CLIENT) {
            Message ack = new Message(MessageType.REGISTER_SUCCESS, "SERVER");
            ack.put("clientId", clientId);
            sendMessage(ack);
        } else {
            // If client skipped explicit REGISTER_CLIENT and sent a request directly
            handleMessage(initialMsg);
        }
        server.notifyStateChanged();
    }

    // [SOCKET] Read incoming messages from the client TCP socket
    @Override
    public void run() {
        try {
            while (active && server.isRunning()) {
                Message msg = Message.readFrom(in); // [SOCKET] Blocking read from client stream
                if (msg == null) {
                    break;
                }
                handleMessage(msg);
            }
        } catch (IOException e) {
            if (active && server.isRunning()) {
                server.log("Client connection closed (" + clientId + "): " + e.getMessage());
            }
        } finally {
            active = false;
            server.unregisterClient(clientId);
            closeQuietly();
        }
    }

    private void handleMessage(Message msg) {
        switch (msg.getType()) {
            case SUBMIT_TASK -> {
                Task task = Task.fromMap(msg.getPayload());
                task.setClientId(clientId);
                server.getTaskManager().submitTask(task);
                server.getPerformanceMonitor().recordTaskSubmitted();
                server.log("Task submitted: " + task.getTaskId() + " (" + task.getTaskType()
                        + ") by " + clientId);

                Message ack = new Message(MessageType.TASK_SUBMITTED, "SERVER", msg.getCorrelationId(),
                        System.currentTimeMillis(), task.toMap());
                sendSafe(ack);
                server.getTaskScheduler().signalWorkerAvailable();
                server.notifyStateChanged();
            }
            case TASK_STATUS -> {
                String taskId = msg.get("taskId");
                Task task = server.getTaskManager().getTask(taskId);
                Message reply = new Message(MessageType.TASK_STATUS, "SERVER", msg.getCorrelationId(),
                        System.currentTimeMillis(), new java.util.LinkedHashMap<>());
                if (task == null) {
                    reply.put("found", "false");
                    reply.put("taskId", taskId != null ? taskId : "");
                } else {
                    reply.put("found", "true");
                    reply.getPayload().putAll(task.toMap());
                    TaskResult result = server.getTaskManager().getResult(taskId);
                    if (result != null) {
                        reply.put("success", String.valueOf(result.isSuccess()));
                        reply.put("output", result.getOutput());
                        reply.put("errorMessage", result.getErrorMessage());
                        reply.put("executionTimeMs", String.valueOf(result.getExecutionTimeMs()));
                    }
                }
                sendSafe(reply);
            }
            case TASK_LIST -> {
                List<Task> tasks = server.getTaskManager().getTasksForClient(clientId);
                Message reply = new Message(MessageType.TASK_LIST, "SERVER", msg.getCorrelationId(),
                        System.currentTimeMillis(), new java.util.LinkedHashMap<>());
                reply.put("count", String.valueOf(tasks.size()));
                for (int i = 0; i < tasks.size(); i++) {
                    Task t = tasks.get(i);
                    String prefix = "task." + i + ".";
                    reply.put(prefix + "taskId", t.getTaskId());
                    reply.put(prefix + "taskType", t.getTaskType().name());
                    reply.put(prefix + "status", t.getStatus().name());
                    if (t.getAssignedWorkerId() != null) {
                        reply.put(prefix + "assignedWorkerId", t.getAssignedWorkerId());
                    }
                    TaskResult res = server.getTaskManager().getResult(t.getTaskId());
                    if (res != null) {
                        reply.put(prefix + "output", res.isSuccess() ? res.getOutput() : "ERROR: " + res.getErrorMessage());
                    }
                }
                sendSafe(reply);
            }
            case SHUTDOWN -> {
                active = false;
            }
            default -> {
                Message err = new Message(MessageType.ERROR, "SERVER");
                err.put("message", "Unsupported client message type: " + msg.getType());
                sendSafe(err);
            }
        }
    }

    // [SOCKET] Thread-safe write to client TCP socket
    public void sendMessage(Message msg) throws IOException {
        synchronized (writeLock) {
            if (!active || socket.isClosed()) {
                throw new IOException("Client socket closed: " + clientId);
            }
            msg.writeTo(out); // [SOCKET] Write framed JSON message
        }
    }

    public void sendSafe(Message msg) {
        try {
            sendMessage(msg);
        } catch (IOException ignored) {
        }
    }

    public boolean isActive() {
        return active && !socket.isClosed();
    }

    public String getClientId() {
        return clientId;
    }

    // [SOCKET] Close the client TCP socket
    public void closeQuietly() {
        active = false;
        try {
            if (!socket.isClosed()) {
                socket.close(); // [SOCKET] Close socket
            }
        } catch (IOException ignored) {
        }
    }
}
