package server;

import common.Message;
import common.MessageType;
import common.TaskResult;
import common.WorkerStatus;
import server.WorkerManager.WorkerInfo;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;

/**
 * Handles the dedicated TCP socket connection for a single registered worker node.
 */
public class WorkerHandler implements Runnable {

    private final Server server;
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final Object writeLock = new Object();

    private final WorkerInfo workerInfo;
    private volatile boolean active = true;

    public WorkerHandler(Server server, Socket socket, DataInputStream in, DataOutputStream out,
                         Message registrationMsg) throws IOException {
        this.server = server;
        this.socket = socket;
        this.in = in;
        this.out = out;

        String workerName = registrationMsg.getOrDefault("workerName", registrationMsg.getSenderId());
        int capacity = Integer.parseInt(registrationMsg.getOrDefault("maxConcurrentTasks", "2"));
        String remoteAddr = socket.getInetAddress().getHostAddress();

        this.workerInfo = server.getWorkerManager().registerWorker(workerName, remoteAddr, capacity, this);

        Message ack = new Message(MessageType.REGISTER_SUCCESS, "SERVER");
        ack.put("workerId", workerInfo.getWorkerId());
        ack.put("heartbeatIntervalMs", String.valueOf(server.getHeartbeatIntervalMs()));
        sendMessage(ack);

        server.log("Worker registered: " + workerInfo.getWorkerId()
                + " (" + workerInfo.getWorkerName() + ", addr=" + remoteAddr
                + ", capacity=" + capacity + ")");
        server.getTaskScheduler().signalWorkerAvailable();
        server.notifyStateChanged();
    }

    // [SOCKET] Read incoming heartbeats and task results from the worker TCP socket
    @Override
    public void run() {
        try {
            while (active && server.isRunning()) {
                Message msg = Message.readFrom(in); // [SOCKET] Blocking read from worker stream
                if (msg == null) {
                    break;
                }
                handleMessage(msg);
            }
        } catch (IOException e) {
            if (active && server.isRunning()) {
                server.log("Worker connection lost (" + workerInfo.getWorkerId() + "): " + e.getMessage());
            }
        } finally {
            active = false;
            server.handleWorkerDisconnect(workerInfo.getWorkerId(), WorkerStatus.DISCONNECTED);
            closeQuietly();
        }
    }

    private void handleMessage(Message msg) {
        switch (msg.getType()) {
            case HEARTBEAT -> {
                server.getWorkerManager().updateHeartbeat(workerInfo.getWorkerId());
                Message ack = new Message(MessageType.HEARTBEAT_ACK, "SERVER");
                sendSafe(ack);
            }
            case TASK_PROCESSING -> {
                String taskId = msg.get("taskId");
                server.getTaskManager().markTaskProcessing(taskId, workerInfo.getWorkerId());
                server.notifyStateChanged();
            }
            case TASK_COMPLETED, TASK_FAILED -> {
                TaskResult result = TaskResult.fromMap(msg.getPayload());
                server.getResultManager().handleWorkerResult(workerInfo.getWorkerId(), result);
            }
            case SHUTDOWN -> {
                active = false;
            }
            default -> server.log("Unexpected message from " + workerInfo.getWorkerId() + ": " + msg.getType());
        }
    }

    // [SOCKET] Thread-safe write to worker TCP socket
    public void sendMessage(Message msg) throws IOException {
        synchronized (writeLock) {
            if (!active || socket.isClosed()) {
                throw new IOException("Worker socket closed: " + workerInfo.getWorkerId());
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

    // [SOCKET] Close the worker TCP socket
    public void closeQuietly() {
        active = false;
        try {
            if (!socket.isClosed()) {
                socket.close(); // [SOCKET] Close socket
            }
        } catch (IOException ignored) {
        }
    }

    public WorkerInfo getWorkerInfo() {
        return workerInfo;
    }
}
