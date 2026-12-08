package common;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Encapsulates the execution outcome of a computational task.
 */
public class TaskResult {

    private final String taskId;
    private final String workerId;
    private final String clientId;
    private final boolean success;
    private final String output;
    private final String errorMessage;
    private final long executionTimeMs;
    private final long completedAt;

    public TaskResult(String taskId, String workerId, String clientId, boolean success,
                      String output, String errorMessage, long executionTimeMs, long completedAt) {
        this.taskId = taskId;
        this.workerId = workerId;
        this.clientId = clientId;
        this.success = success;
        this.output = output != null ? output : "";
        this.errorMessage = errorMessage != null ? errorMessage : "";
        this.executionTimeMs = executionTimeMs;
        this.completedAt = completedAt;
    }

    public static TaskResult success(String taskId, String workerId, String clientId,
                                     String output, long executionTimeMs) {
        return new TaskResult(taskId, workerId, clientId, true, output, "",
                executionTimeMs, System.currentTimeMillis());
    }

    public static TaskResult failure(String taskId, String workerId, String clientId,
                                     String errorMessage, long executionTimeMs) {
        return new TaskResult(taskId, workerId, clientId, false, "", errorMessage,
                executionTimeMs, System.currentTimeMillis());
    }

    public String getTaskId() {
        return taskId;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getClientId() {
        return clientId;
    }

    public boolean isSuccess() {
        return success;
    }

    public String getOutput() {
        return output;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public long getExecutionTimeMs() {
        return executionTimeMs;
    }

    public long getCompletedAt() {
        return completedAt;
    }

    public Map<String, String> toMap() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("taskId", taskId);
        if (workerId != null) {
            map.put("workerId", workerId);
        }
        if (clientId != null) {
            map.put("clientId", clientId);
        }
        map.put("success", String.valueOf(success));
        map.put("output", output);
        map.put("errorMessage", errorMessage);
        map.put("executionTimeMs", String.valueOf(executionTimeMs));
        map.put("completedAt", String.valueOf(completedAt));
        return map;
    }

    public static TaskResult fromMap(Map<String, String> map) {
        String taskId = map.get("taskId");
        String workerId = map.get("workerId");
        String clientId = map.get("clientId");
        boolean success = Boolean.parseBoolean(map.get("success"));
        String output = map.getOrDefault("output", "");
        String errorMessage = map.getOrDefault("errorMessage", "");
        long execMs = Long.parseLong(map.getOrDefault("executionTimeMs", "0"));
        long completedAt = Long.parseLong(map.getOrDefault("completedAt", "0"));
        return new TaskResult(taskId, workerId, clientId, success, output, errorMessage, execMs, completedAt);
    }

    @Override
    public String toString() {
        return String.format("TaskResult{taskId='%s', workerId='%s', success=%s, timeMs=%d}",
                taskId, workerId, success, executionTimeMs);
    }
}
