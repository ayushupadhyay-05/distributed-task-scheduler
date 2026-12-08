package server;

import server.WorkerManager.WorkerInfo;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Implements scheduling and load-balancing algorithms for selecting
 * an eligible worker node for an incoming task.
 */
public class LoadBalancer {

    public enum Algorithm {
        ROUND_ROBIN("ROUND ROBIN"),
        LEAST_LOADED("LEAST LOADED"),
        PRIORITY("PRIORITY (LEAST LOADED)");

        private final String displayName;

        Algorithm(String displayName) {
            this.displayName = displayName;
        }

        public String getDisplayName() {
            return displayName;
        }

        public static Algorithm fromString(String raw) {
            if (raw == null) {
                return ROUND_ROBIN;
            }
            String norm = raw.trim().toUpperCase().replace('-', '_').replace(' ', '_');
            return switch (norm) {
                case "LEAST_LOADED", "LEAST", "LL" -> LEAST_LOADED;
                case "PRIORITY", "PRIO" -> PRIORITY;
                default -> ROUND_ROBIN;
            };
        }
    }

    private volatile Algorithm algorithm;
    private final AtomicInteger roundRobinCursor = new AtomicInteger(0);

    public LoadBalancer(Algorithm initialAlgorithm) {
        this.algorithm = initialAlgorithm != null ? initialAlgorithm : Algorithm.ROUND_ROBIN;
    }

    public Algorithm getAlgorithm() {
        return algorithm;
    }

    public void setAlgorithm(Algorithm algorithm) {
        if (algorithm != null) {
            this.algorithm = algorithm;
        }
    }

    /**
     * Selects one worker from the non-empty list of eligible workers according
     * to the active scheduling algorithm.
     */
    public WorkerInfo selectWorker(List<WorkerInfo> eligibleWorkers) {
        if (eligibleWorkers == null || eligibleWorkers.isEmpty()) {
            return null;
        }

        return switch (algorithm) {
            case ROUND_ROBIN -> selectRoundRobin(eligibleWorkers);
            case LEAST_LOADED, PRIORITY -> selectLeastLoaded(eligibleWorkers);
        };
    }

    private WorkerInfo selectRoundRobin(List<WorkerInfo> eligibleWorkers) {
        int idx = Math.floorMod(roundRobinCursor.getAndIncrement(), eligibleWorkers.size());
        return eligibleWorkers.get(idx);
    }

    private WorkerInfo selectLeastLoaded(List<WorkerInfo> eligibleWorkers) {
        WorkerInfo best = null;
        int minActive = Integer.MAX_VALUE;
        int minCompleted = Integer.MAX_VALUE;

        for (WorkerInfo candidate : eligibleWorkers) {
            int active = candidate.getActiveTasks();
            int completed = candidate.getCompletedTasks();
            if (active < minActive || (active == minActive && completed < minCompleted)) {
                minActive = active;
                minCompleted = completed;
                best = candidate;
            }
        }
        return best;
    }
}
