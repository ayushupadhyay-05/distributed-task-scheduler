package common;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a computational task submitted by a client and scheduled to a worker.
 */
public class Task {

    /**
     * Supported computational task types.
     */
    public enum TaskType {
        PRIME_GENERATION("Prime Number Generation"),
        FACTORIAL("Factorial Calculation"),
        ARRAY_SORTING("Array Sorting"),
        MATRIX_MULTIPLICATION("Matrix Multiplication"),
        WORD_COUNT("Word Count");

        private final String displayName;

        TaskType(String displayName) {
            this.displayName = displayName;
        }

        public String getDisplayName() {
            return displayName;
        }
    }

    private final String taskId;
    private String clientId;
    private final TaskType taskType;
    private final Map<String, String> parameters;
    private int priority;
    private long sequenceNumber;
    private volatile TaskStatus status;
    private volatile String assignedWorkerId;
    private volatile int attemptCount;
    private final long submittedAt;
    private volatile long assignedAt;
    private volatile long startedAt;
    private volatile long completedAt;

    public Task(TaskType taskType, Map<String, String> parameters) {
        this("TASK-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                null, taskType, parameters, 0, System.currentTimeMillis());
    }

    public Task(String taskId, String clientId, TaskType taskType,
                Map<String, String> parameters, int priority, long submittedAt) {
        this.taskId = taskId;
        this.clientId = clientId;
        this.taskType = taskType;
        this.parameters = parameters != null ? new LinkedHashMap<>(parameters) : new LinkedHashMap<>();
        this.priority = priority;
        this.status = TaskStatus.PENDING;
        this.submittedAt = submittedAt;
        this.attemptCount = 0;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public TaskType getTaskType() {
        return taskType;
    }

    public Map<String, String> getParameters() {
        return Collections.unmodifiableMap(parameters);
    }

    public String getParameter(String key) {
        return parameters.get(key);
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public long getSequenceNumber() {
        return sequenceNumber;
    }

    public void setSequenceNumber(long sequenceNumber) {
        this.sequenceNumber = sequenceNumber;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public void setStatus(TaskStatus status) {
        this.status = status;
    }

    public String getAssignedWorkerId() {
        return assignedWorkerId;
    }

    public void setAssignedWorkerId(String assignedWorkerId) {
        this.assignedWorkerId = assignedWorkerId;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public void incrementAttemptCount() {
        this.attemptCount++;
    }

    public void setAttemptCount(int attemptCount) {
        this.attemptCount = attemptCount;
    }

    public long getSubmittedAt() {
        return submittedAt;
    }

    public long getAssignedAt() {
        return assignedAt;
    }

    public void setAssignedAt(long assignedAt) {
        this.assignedAt = assignedAt;
    }

    public long getStartedAt() {
        return startedAt;
    }

    public void setStartedAt(long startedAt) {
        this.startedAt = startedAt;
    }

    public long getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(long completedAt) {
        this.completedAt = completedAt;
    }

    /**
     * Serializes task fields into a flat string map for protocol transmission.
     */
    public Map<String, String> toMap() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("taskId", taskId);
        if (clientId != null) {
            map.put("clientId", clientId);
        }
        map.put("taskType", taskType.name());
        map.put("priority", String.valueOf(priority));
        map.put("sequenceNumber", String.valueOf(sequenceNumber));
        map.put("status", status.name());
        if (assignedWorkerId != null) {
            map.put("assignedWorkerId", assignedWorkerId);
        }
        map.put("attemptCount", String.valueOf(attemptCount));
        map.put("submittedAt", String.valueOf(submittedAt));
        map.put("assignedAt", String.valueOf(assignedAt));
        map.put("startedAt", String.valueOf(startedAt));
        map.put("completedAt", String.valueOf(completedAt));
        for (Map.Entry<String, String> entry : parameters.entrySet()) {
            map.put("param." + entry.getKey(), entry.getValue());
        }
        return map;
    }

    /**
     * Reconstructs a Task from a flat string map received over the protocol.
     */
    public static Task fromMap(Map<String, String> map) {
        String taskId = map.get("taskId");
        String clientId = map.get("clientId");
        TaskType taskType = TaskType.valueOf(map.get("taskType"));
        int priority = parseIntOrDefault(map.get("priority"), 0);
        long submittedAt = parseLongOrDefault(map.get("submittedAt"), System.currentTimeMillis());

        Map<String, String> params = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            if (entry.getKey().startsWith("param.")) {
                params.put(entry.getKey().substring("param.".length()), entry.getValue());
            }
        }

        Task task = new Task(taskId, clientId, taskType, params, priority, submittedAt);
        task.setSequenceNumber(parseLongOrDefault(map.get("sequenceNumber"), 0L));
        String statusStr = map.get("status");
        if (statusStr != null && !statusStr.isEmpty()) {
            task.setStatus(TaskStatus.valueOf(statusStr));
        }
        task.setAssignedWorkerId(map.get("assignedWorkerId"));
        task.setAttemptCount(parseIntOrDefault(map.get("attemptCount"), 0));
        task.setAssignedAt(parseLongOrDefault(map.get("assignedAt"), 0L));
        task.setStartedAt(parseLongOrDefault(map.get("startedAt"), 0L));
        task.setCompletedAt(parseLongOrDefault(map.get("completedAt"), 0L));
        return task;
    }

    private static int parseIntOrDefault(String value, int defaultVal) {
        if (value == null || value.isEmpty()) {
            return defaultVal;
        }
        return Integer.parseInt(value);
    }

    private static long parseLongOrDefault(String value, long defaultVal) {
        if (value == null || value.isEmpty()) {
            return defaultVal;
        }
        return Long.parseLong(value);
    }

    @Override
    public String toString() {
        return String.format("Task{id='%s', type=%s, status=%s, worker='%s', attempts=%d}",
                taskId, taskType, status, assignedWorkerId, attemptCount);
    }
}
