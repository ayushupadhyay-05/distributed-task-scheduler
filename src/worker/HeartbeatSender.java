package worker;

import common.Message;
import common.MessageType;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Periodically sends HEARTBEAT messages from a worker node to the central server.
 */
public class HeartbeatSender {

    private final Worker worker;
    private final long intervalMs;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile long lastHeartbeatSentAt;

    public HeartbeatSender(Worker worker, long intervalMs) {
        this.worker = worker;
        this.intervalMs = Math.max(200L, intervalMs);
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "WorkerHeartbeat-" + worker.getWorkerId());
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            scheduler.scheduleAtFixedRate(this::sendHeartbeat, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        }
    }

    private void sendHeartbeat() {
        if (!running.get() || !worker.isRunning()) {
            return;
        }
        try {
            Message msg = new Message(MessageType.HEARTBEAT, worker.getWorkerId());
            msg.put("activeTasks", String.valueOf(worker.getActiveTaskCount()));
            msg.put("completedTasks", String.valueOf(worker.getCompletedTaskCount()));
            worker.sendMessage(msg);
            lastHeartbeatSentAt = System.currentTimeMillis();
            worker.notifyHeartbeatSent(lastHeartbeatSentAt);
        } catch (IOException e) {
            running.set(false);
        }
    }

    public long getLastHeartbeatSentAt() {
        return lastHeartbeatSentAt;
    }

    public void stop() {
        running.set(false);
        scheduler.shutdownNow();
    }
}
