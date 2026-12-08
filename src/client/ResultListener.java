package client;

import common.Message;
import common.TaskResult;

import java.io.DataInputStream;
import java.io.IOException;

/**
 * Background listener thread on the client that receives task acknowledgments,
 * status responses, and asynchronous task results from the central server.
 */
public class ResultListener implements Runnable {

    private final Client client;
    private final DataInputStream in;

    public ResultListener(Client client, DataInputStream in) {
        this.client = client;
        this.in = in;
    }

    // [SOCKET] Background TCP receive loop for async results and replies
    @Override
    public void run() {
        String reason = "Disconnected from server";
        try {
            while (client.isConnected()) {
                Message msg = Message.readFrom(in); // [SOCKET] Blocking read from client stream
                if (msg == null) {
                    reason = "Server closed connection";
                    break;
                }
                handleMessage(msg);
            }
        } catch (IOException e) {
            if (client.isConnected()) {
                reason = "Connection lost: " + e.getMessage();
            } else {
                reason = "Client closed";
            }
        } finally {
            client.handleDisconnect(reason);
        }
    }

    private void handleMessage(Message msg) {
        switch (msg.getType()) {
            case TASK_SUBMITTED, TASK_STATUS, TASK_LIST, ERROR -> client.completeCorrelatedReply(msg);
            case RESULT -> {
                TaskResult result = TaskResult.fromMap(msg.getPayload());
                client.onResultReceived(result);
            }
            case SHUTDOWN -> {
                client.handleDisconnect("Server is shutting down");
            }
            default -> {
                // Ignore unexpected message types
            }
        }
    }
}
