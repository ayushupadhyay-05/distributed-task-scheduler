package server;

import server.WorkerManager.WorkerInfo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Collects execution metrics, worker utilization statistics, and per-algorithm
 * performance summaries for analysis and comparison.
 */
public class PerformanceMonitor {

    public static class AlgorithmSnapshot {
        private final String algorithmName;
        private final int totalTasks;
        private final int completedTasks;
        private final int failedTasks;
        private final int reassignedTasks;
        private final double averageExecutionTimeMs;
        private final long totalCompletionTimeMs;
        private final double avgUtilizationPercent;

        public AlgorithmSnapshot(String algorithmName, int totalTasks, int completedTasks,
                                 int failedTasks, int reassignedTasks,
                                 double averageExecutionTimeMs, long totalCompletionTimeMs,
                                 double avgUtilizationPercent) {
            this.algorithmName = algorithmName;
            this.totalTasks = totalTasks;
            this.completedTasks = completedTasks;
            this.failedTasks = failedTasks;
            this.reassignedTasks = reassignedTasks;
            this.averageExecutionTimeMs = averageExecutionTimeMs;
            this.totalCompletionTimeMs = totalCompletionTimeMs;
            this.avgUtilizationPercent = avgUtilizationPercent;
        }

        public String getAlgorithmName() { return algorithmName; }
        public int getTotalTasks() { return totalTasks; }
        public int getCompletedTasks() { return completedTasks; }
        public int getFailedTasks() { return failedTasks; }
        public int getReassignedTasks() { return reassignedTasks; }
        public double getAverageExecutionTimeMs() { return averageExecutionTimeMs; }
        public long getTotalCompletionTimeMs() { return totalCompletionTimeMs; }
        public double getAvgUtilizationPercent() { return avgUtilizationPercent; }
    }

    private final long serverStartTimeMs = System.currentTimeMillis();
    private volatile long workloadStartTimeMs = 0L;
    private volatile long lastCompletionTimeMs = 0L;

    private final AtomicInteger totalSubmitted = new AtomicInteger(0);
    private final AtomicInteger completedTasks = new AtomicInteger(0);
    private final AtomicInteger failedTasks = new AtomicInteger(0);
    private final AtomicInteger reassignedTasks = new AtomicInteger(0);
    private final AtomicInteger duplicateResultsSuppressed = new AtomicInteger(0);
    private final AtomicLong totalExecutionTimeMs = new AtomicLong(0);

    private final ConcurrentHashMap<String, AtomicInteger> workerAssignments = new ConcurrentHashMap<>();
    private final List<AlgorithmSnapshot> comparisonHistory = new ArrayList<>();

    public synchronized void recordTaskSubmitted() {
        long now = System.currentTimeMillis();
        if (workloadStartTimeMs == 0L) {
            workloadStartTimeMs = now;
        }
        totalSubmitted.incrementAndGet();
    }

    public void recordTaskAssigned(String workerId) {
        workerAssignments.computeIfAbsent(workerId, k -> new AtomicInteger(0)).incrementAndGet();
    }

    public synchronized void recordTaskCompleted(boolean success, long executionTimeMs) {
        lastCompletionTimeMs = System.currentTimeMillis();
        if (success) {
            completedTasks.incrementAndGet();
        } else {
            failedTasks.incrementAndGet();
        }
        if (executionTimeMs > 0) {
            totalExecutionTimeMs.addAndGet(executionTimeMs);
        }
    }

    public void recordTaskReassigned() {
        reassignedTasks.incrementAndGet();
    }

    public void recordDuplicateSuppressed() {
        duplicateResultsSuppressed.incrementAndGet();
    }

    public int getTotalSubmitted() { return totalSubmitted.get(); }
    public int getCompletedTasks() { return completedTasks.get(); }
    public int getFailedTasks() { return failedTasks.get(); }
    public int getReassignedTasks() { return reassignedTasks.get(); }
    public int getDuplicateResultsSuppressed() { return duplicateResultsSuppressed.get(); }

    public double getAverageExecutionTimeMs() {
        int finished = completedTasks.get() + failedTasks.get();
        if (finished == 0) {
            return 0.0;
        }
        return (double) totalExecutionTimeMs.get() / finished;
    }

    public long getTotalWorkloadCompletionTimeMs() {
        if (workloadStartTimeMs == 0L || lastCompletionTimeMs < workloadStartTimeMs) {
            return 0L;
        }
        return lastCompletionTimeMs - workloadStartTimeMs;
    }

    public double computeWorkerUtilization(WorkerInfo worker) {
        long elapsed = Math.max(1L, System.currentTimeMillis() - worker.getRegisteredAt());
        long capacityElapsed = elapsed * Math.max(1, worker.getMaxConcurrentTasks());
        double pct = (worker.getTotalBusyTimeMs() * 100.0) / capacityElapsed;
        return Math.min(100.0, pct);
    }

    /**
     * Captures a snapshot of the current run for algorithm comparison and resets workload counters.
     */
    public synchronized AlgorithmSnapshot captureAndResetWorkload(String algorithmName,
                                                                   Collection<WorkerInfo> workers) {
        double avgUtil = 0.0;
        if (workers != null && !workers.isEmpty()) {
            double sum = 0.0;
            for (WorkerInfo w : workers) {
                sum += computeWorkerUtilization(w);
            }
            avgUtil = sum / workers.size();
        }

        AlgorithmSnapshot snapshot = new AlgorithmSnapshot(
                algorithmName,
                totalSubmitted.get(),
                completedTasks.get(),
                failedTasks.get(),
                reassignedTasks.get(),
                getAverageExecutionTimeMs(),
                getTotalWorkloadCompletionTimeMs(),
                avgUtil
        );
        comparisonHistory.add(snapshot);

        // Reset counters for next comparison run
        workloadStartTimeMs = 0L;
        lastCompletionTimeMs = 0L;
        totalSubmitted.set(0);
        completedTasks.set(0);
        failedTasks.set(0);
        reassignedTasks.set(0);
        duplicateResultsSuppressed.set(0);
        totalExecutionTimeMs.set(0);
        workerAssignments.clear();

        return snapshot;
    }

    public synchronized List<AlgorithmSnapshot> getComparisonHistory() {
        return new ArrayList<>(comparisonHistory);
    }

    public String formatPerformanceReport(Collection<WorkerInfo> workers, LoadBalancer.Algorithm algorithm) {
        StringBuilder sb = new StringBuilder();
        sb.append("====================================\n");
        sb.append("         PERFORMANCE REPORT\n");
        sb.append("====================================\n\n");
        sb.append("Scheduling Algorithm: ").append(algorithm.getDisplayName()).append('\n');
        sb.append("Server Uptime: ").append(String.format("%.2f", (System.currentTimeMillis() - serverStartTimeMs) / 1000.0)).append(" s\n");
        sb.append("Total Tasks: ").append(totalSubmitted.get()).append('\n');
        sb.append("Completed Tasks: ").append(completedTasks.get()).append('\n');
        sb.append("Failed Tasks: ").append(failedTasks.get()).append('\n');
        sb.append("Reassigned Tasks: ").append(reassignedTasks.get()).append('\n');
        sb.append("Duplicates Suppressed: ").append(duplicateResultsSuppressed.get()).append("\n\n");

        if (workers != null && !workers.isEmpty()) {
            for (WorkerInfo w : workers) {
                int assigned = workerAssignments.getOrDefault(w.getWorkerId(), new AtomicInteger(0)).get();
                double util = computeWorkerUtilization(w);
                sb.append(w.getWorkerId()).append(" (").append(w.getWorkerName()).append("):\n");
                sb.append("  Assigned Tasks: ").append(assigned).append('\n');
                sb.append("  Completed Tasks: ").append(w.getCompletedTasks()).append('\n');
                sb.append("  Utilization: ").append(String.format("%.2f%%", util)).append("\n\n");
            }
        }

        sb.append(String.format("Average Execution Time: %.3f seconds (%.1f ms)%n",
                getAverageExecutionTimeMs() / 1000.0, getAverageExecutionTimeMs()));
        sb.append(String.format("Total Completion Time: %.3f seconds (%d ms)%n",
                getTotalWorkloadCompletionTimeMs() / 1000.0, getTotalWorkloadCompletionTimeMs()));
        sb.append("====================================");
        return sb.toString();
    }

    public synchronized String formatComparisonReport() {
        if (comparisonHistory.isEmpty()) {
            return "No algorithm comparison snapshots recorded yet.";
        }
        StringBuilder sb = new StringBuilder();
        sb.append("=========================================================\n");
        sb.append("            SCHEDULING ALGORITHM COMPARISON\n");
        sb.append("=========================================================\n");
        sb.append(String.format("%-24s %6s %6s %9s %10s%n",
                "Algorithm", "Total", "Done", "AvgMs", "TotalMs"));
        sb.append("---------------------------------------------------------\n");
        for (AlgorithmSnapshot s : comparisonHistory) {
            sb.append(String.format("%-24s %6d %6d %9.1f %10d%n",
                    s.getAlgorithmName(), s.getTotalTasks(), s.getCompletedTasks(),
                    s.getAverageExecutionTimeMs(), s.getTotalCompletionTimeMs()));
        }
        sb.append("=========================================================");
        return sb.toString();
    }
}
