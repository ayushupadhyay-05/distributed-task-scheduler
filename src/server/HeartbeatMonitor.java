package server;

import common.WorkerStatus;
import server.WorkerManager.WorkerInfo;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Periodically inspects registered workers' heartbeat timestamps to detect
 * unresponsive or crashed nodes and trigger automatic task reallocation.
 */
public class HeartbeatMonitor {

    private final Server server;
    private final WorkerManager workerManager;
    private final long heartbeatTimeoutMs;
    private final long checkIntervalMs;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public HeartbeatMonitor(Server server, WorkerManager workerManager, long heartbeatTimeoutMs) {
        this.server = server;
        this.workerManager = workerManager;
        this.heartbeatTimeoutMs = Math.max(500L, heartbeatTimeoutMs);
        this.checkIntervalMs = Math.max(200L, Math.min(2000L, this.heartbeatTimeoutMs / 3));
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "HeartbeatMonitor");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            scheduler.scheduleAtFixedRate(this::checkHeartbeats,
                    checkIntervalMs, checkIntervalMs, TimeUnit.MILLISECONDS);
        }
    }

    private void checkHeartbeats() {
        if (!running.get()) {
            return;
        }
        long now = System.currentTimeMillis();
        for (WorkerInfo worker : workerManager.getAllWorkers()) {
            if (worker.isAlive() && (now - worker.getLastHeartbeat()) > heartbeatTimeoutMs) {
                server.log("Heartbeat timeout detected for " + worker.getWorkerId()
                        + " (silent for " + (now - worker.getLastHeartbeat()) + " ms)");
                server.handleWorkerDisconnect(worker.getWorkerId(), WorkerStatus.UNAVAILABLE);
                worker.getHandler().closeQuietly();
            }
        }
    }

    public long getHeartbeatTimeoutMs() {
        return heartbeatTimeoutMs;
    }

    public void stop() {
        running.set(false);
        scheduler.shutdownNow();
    }
}
