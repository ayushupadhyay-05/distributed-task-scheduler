package server;

import common.Message;
import common.MessageType;
import common.TaskResult;
import server.TaskManager.ResultOutcome;
import server.WorkerManager.WorkerInfo;

import java.util.Map;

/**
 * Processes task completion and failure results received from workers,
 * suppresses duplicates, updates metrics, and forwards results to clients.
 */
public class ResultManager {

    private final Server server;
    private final TaskManager taskManager;
    private final WorkerManager workerManager;
    private final PerformanceMonitor performanceMonitor;
    private final TaskScheduler taskScheduler;

    public ResultManager(Server server, TaskManager taskManager, WorkerManager workerManager,
                         PerformanceMonitor performanceMonitor, TaskScheduler taskScheduler) {
        this.server = server;
        this.taskManager = taskManager;
        this.workerManager = workerManager;
        this.performanceMonitor = performanceMonitor;
        this.taskScheduler = taskScheduler;
    }

    public void handleWorkerResult(String workerId, TaskResult result) {
        WorkerInfo worker = workerManager.getWorker(workerId);
        if (worker != null) {
            worker.releaseTaskSlot(result.getTaskId(), true, result.isSuccess(), result.getExecutionTimeMs());
            taskScheduler.signalWorkerAvailable();
        }

        ResultOutcome outcome = taskManager.recordResult(result);
        switch (outcome) {
            case UNKNOWN_TASK -> server.log("Received result for unknown task: " + result.getTaskId());
            case DUPLICATE_SUPPRESSED -> {
                performanceMonitor.recordDuplicateSuppressed();
                server.log("Suppressed duplicate result for already completed task "
                        + result.getTaskId() + " from " + workerId);
            }
            case RECORDED_SUCCESS, RECORDED_FAILURE -> {
                performanceMonitor.recordTaskCompleted(result.isSuccess(), result.getExecutionTimeMs());
                server.log("Task " + result.getTaskId() + " "
                        + (result.isSuccess() ? "COMPLETED" : "FAILED")
                        + " by " + workerId + " in " + result.getExecutionTimeMs() + " ms");
                forwardResultToClient(result);
            }
        }
        server.notifyStateChanged();
    }

    private void forwardResultToClient(TaskResult result) {
        if (result.getClientId() == null) {
            return;
        }
        ClientHandler client = server.getClient(result.getClientId());
        if (client != null && client.isActive()) {
            Map<String, String> payload = result.toMap();
            payload.put("status", result.isSuccess() ? "COMPLETED" : "FAILED");
            Message msg = new Message(MessageType.RESULT, "SERVER", payload);
            client.sendSafe(msg);
        }
    }
}
