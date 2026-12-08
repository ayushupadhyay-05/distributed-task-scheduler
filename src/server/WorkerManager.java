package server;

import common.WorkerStatus;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Maintains the registry of connected worker nodes, their availability status,
 * active workloads, capacity limits, and heartbeat timestamps.
 */
public class WorkerManager {

    /**
     * Thread-safe metadata and runtime metrics for a single registered worker.
     */
    public static class WorkerInfo {
        private final String workerId;
        private final String workerName;
        private final String remoteAddress;
        private final int maxConcurrentTasks;
        private final WorkerHandler handler;
        private final long registeredAt;

        private volatile WorkerStatus status;
        private volatile long lastHeartbeat;
        private final AtomicInteger activeTasks = new AtomicInteger(0);
        private final AtomicInteger completedTasks = new AtomicInteger(0);
        private final AtomicInteger failedTasks = new AtomicInteger(0);
        private final AtomicLong totalBusyTimeMs = new AtomicLong(0);
        private final Set<String> assignedTaskIds = ConcurrentHashMap.newKeySet();

        public WorkerInfo(String workerId, String workerName, String remoteAddress,
                          int maxConcurrentTasks, WorkerHandler handler) {
            this.workerId = workerId;
            this.workerName = workerName;
            this.remoteAddress = remoteAddress;
            this.maxConcurrentTasks = Math.max(1, maxConcurrentTasks);
            this.handler = handler;
            this.registeredAt = System.currentTimeMillis();
            this.lastHeartbeat = this.registeredAt;
            this.status = WorkerStatus.AVAILABLE;
        }

        public String getWorkerId() {
            return workerId;
        }

        public String getWorkerName() {
            return workerName;
        }

        public String getRemoteAddress() {
            return remoteAddress;
        }

        public int getMaxConcurrentTasks() {
            return maxConcurrentTasks;
        }

        public WorkerHandler getHandler() {
            return handler;
        }

        public long getRegisteredAt() {
            return registeredAt;
        }

        public WorkerStatus getStatus() {
            return status;
        }

        public void setStatus(WorkerStatus status) {
            this.status = status;
        }

        public long getLastHeartbeat() {
            return lastHeartbeat;
        }

        public void updateHeartbeat() {
            this.lastHeartbeat = System.currentTimeMillis();
        }

        public int getActiveTasks() {
            return activeTasks.get();
        }

        public int getCompletedTasks() {
            return completedTasks.get();
        }

        public int getFailedTasks() {
            return failedTasks.get();
        }

        public long getTotalBusyTimeMs() {
            return totalBusyTimeMs.get();
        }

        public Set<String> getAssignedTaskIds() {
            return assignedTaskIds;
        }

        public boolean isAlive() {
            return status == WorkerStatus.AVAILABLE || status == WorkerStatus.BUSY;
        }

        public boolean hasCapacity() {
            return isAlive() && activeTasks.get() < maxConcurrentTasks;
        }

        public synchronized boolean tryReserveSlot(String taskId) {
            if (!isAlive() || activeTasks.get() >= maxConcurrentTasks) {
                return false;
            }
            assignedTaskIds.add(taskId);
            int current = activeTasks.incrementAndGet();
            if (current > 0) {
                status = WorkerStatus.BUSY;
            }
            return true;
        }

        public synchronized void releaseTaskSlot(String taskId, boolean completed, boolean success, long execTimeMs) {
            boolean removed = assignedTaskIds.remove(taskId);
            if (removed) {
                int remaining = activeTasks.updateAndGet(v -> Math.max(0, v - 1));
                if (isAlive()) {
                    status = remaining == 0 ? WorkerStatus.AVAILABLE : WorkerStatus.BUSY;
                }
            }
            if (completed) {
                if (success) {
                    completedTasks.incrementAndGet();
                } else {
                    failedTasks.incrementAndGet();
                }
                if (execTimeMs > 0) {
                    totalBusyTimeMs.addAndGet(execTimeMs);
                }
            }
        }

        public synchronized List<String> drainAssignedTasksAndMarkUnavailable(WorkerStatus newStatus) {
            this.status = newStatus;
            List<String> orphaned = new ArrayList<>(assignedTaskIds);
            assignedTaskIds.clear();
            activeTasks.set(0);
            return orphaned;
        }
    }

    private final ConcurrentHashMap<String, WorkerInfo> workers = new ConcurrentHashMap<>();
    private final AtomicInteger idSequence = new AtomicInteger(0);

    public WorkerInfo registerWorker(String workerName, String remoteAddress,
                                     int maxConcurrentTasks, WorkerHandler handler) {
        String workerId = "WORKER-" + idSequence.incrementAndGet();
        String safeName = (workerName != null && !workerName.isBlank()) ? workerName : workerId;
        WorkerInfo info = new WorkerInfo(workerId, safeName, remoteAddress, maxConcurrentTasks, handler);
        workers.put(workerId, info);
        return info;
    }

    public WorkerInfo getWorker(String workerId) {
        return workerId != null ? workers.get(workerId) : null;
    }

    public Collection<WorkerInfo> getAllWorkers() {
        return new ArrayList<>(workers.values());
    }

    public List<WorkerInfo> getEligibleWorkers() {
        List<WorkerInfo> eligible = new ArrayList<>();
        for (WorkerInfo info : workers.values()) {
            if (info.hasCapacity()) {
                eligible.add(info);
            }
        }
        return eligible;
    }

    public int getActiveWorkerCount() {
        int count = 0;
        for (WorkerInfo info : workers.values()) {
            if (info.isAlive()) {
                count++;
            }
        }
        return count;
    }

    public void updateHeartbeat(String workerId) {
        WorkerInfo info = workers.get(workerId);
        if (info != null && info.isAlive()) {
            info.updateHeartbeat();
        }
    }

    public List<String> markWorkerOffline(String workerId, WorkerStatus offlineStatus) {
        WorkerInfo info = workers.get(workerId);
        if (info == null) {
            return List.of();
        }
        return info.drainAssignedTasksAndMarkUnavailable(offlineStatus);
    }

    public String formatWorkerMonitor(LoadBalancer.Algorithm currentAlgorithm) {
        StringBuilder sb = new StringBuilder();
        sb.append("====================================\n");
        sb.append("           WORKER MONITOR\n");
        sb.append("====================================\n\n");
        if (workers.isEmpty()) {
            sb.append("No workers registered.\n\n");
        } else {
            for (WorkerInfo w : workers.values()) {
                sb.append(w.getWorkerId()).append(" (").append(w.getWorkerName()).append("):\n");
                sb.append("Status: ").append(w.getStatus()).append('\n');
                sb.append("Active Tasks: ").append(w.getActiveTasks())
                  .append(" / ").append(w.getMaxConcurrentTasks()).append('\n');
                sb.append("Completed Tasks: ").append(w.getCompletedTasks()).append('\n');
                sb.append("Failed Tasks: ").append(w.getFailedTasks()).append("\n\n");
            }
        }
        sb.append("Scheduling Algorithm: ").append(currentAlgorithm.getDisplayName()).append('\n');
        sb.append("====================================");
        return sb.toString();
    }
}
