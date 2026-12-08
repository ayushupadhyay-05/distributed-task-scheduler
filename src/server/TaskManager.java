package server;

import common.Task;
import common.TaskResult;
import common.TaskStatus;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages the centralized pending task queue, task lifecycle states,
 * assignment history, and completed results with duplicate suppression.
 */
public class TaskManager {

    public enum ResultOutcome {
        RECORDED_SUCCESS,
        RECORDED_FAILURE,
        DUPLICATE_SUPPRESSED,
        UNKNOWN_TASK
    }

    private final BlockingQueue<Task> pendingQueue = new PriorityBlockingQueue<>(64,
            Comparator.comparingInt(Task::getPriority).reversed()
                      .thenComparingLong(Task::getSequenceNumber));

    private final ConcurrentHashMap<String, Task> allTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TaskResult> results = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> clientTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<String>> assignmentHistory = new ConcurrentHashMap<>();
    private final AtomicLong sequenceGenerator = new AtomicLong(0);

    public void submitTask(Task task) {
        task.setSequenceNumber(sequenceGenerator.incrementAndGet());
        task.setStatus(TaskStatus.PENDING);
        allTasks.put(task.getTaskId(), task);
        if (task.getClientId() != null) {
            clientTasks.computeIfAbsent(task.getClientId(), k -> new CopyOnWriteArrayList<>())
                       .add(task.getTaskId());
        }
        pendingQueue.offer(task);
    }

    public Task takeNextPendingTask() throws InterruptedException {
        return pendingQueue.take();
    }

    public void recordAssignment(String taskId, String workerId) {
        assignmentHistory.computeIfAbsent(taskId, k -> new CopyOnWriteArrayList<>()).add(workerId);
    }

    public List<String> getAssignmentHistory(String taskId) {
        List<String> history = assignmentHistory.get(taskId);
        return history != null ? Collections.unmodifiableList(history) : List.of();
    }

    public void markTaskProcessing(String taskId, String workerId) {
        Task task = allTasks.get(taskId);
        if (task == null) {
            return;
        }
        synchronized (task) {
            if (task.getStatus() == TaskStatus.COMPLETED || task.getStatus() == TaskStatus.FAILED) {
                return;
            }
            if (workerId.equals(task.getAssignedWorkerId())) {
                task.setStatus(TaskStatus.PROCESSING);
                task.setStartedAt(System.currentTimeMillis());
            }
        }
    }

    /**
     * Re-queues an unfinished task after a worker failure or send failure.
     * Returns true if the task was unfinished and re-queued.
     */
    public boolean requeueUnfinishedTask(String taskId) {
        Task task = allTasks.get(taskId);
        if (task == null) {
            return false;
        }
        synchronized (task) {
            TaskStatus current = task.getStatus();
            if (current == TaskStatus.COMPLETED || current == TaskStatus.FAILED) {
                return false;
            }
            task.setAssignedWorkerId(null);
            task.setStatus(TaskStatus.REASSIGNED);
            task.setSequenceNumber(sequenceGenerator.incrementAndGet());
            pendingQueue.offer(task);
            return true;
        }
    }

    /**
     * Atomically records a task execution result, suppressing duplicates if already completed.
     */
    public ResultOutcome recordResult(TaskResult result) {
        Task task = allTasks.get(result.getTaskId());
        if (task == null) {
            return ResultOutcome.UNKNOWN_TASK;
        }
        synchronized (task) {
            if (task.getStatus() == TaskStatus.COMPLETED) {
                return ResultOutcome.DUPLICATE_SUPPRESSED;
            }
            task.setCompletedAt(result.getCompletedAt());
            task.setAssignedWorkerId(result.getWorkerId());
            results.put(task.getTaskId(), result);
            if (result.isSuccess()) {
                task.setStatus(TaskStatus.COMPLETED);
                return ResultOutcome.RECORDED_SUCCESS;
            } else {
                task.setStatus(TaskStatus.FAILED);
                return ResultOutcome.RECORDED_FAILURE;
            }
        }
    }

    public Task getTask(String taskId) {
        return taskId != null ? allTasks.get(taskId) : null;
    }

    public TaskResult getResult(String taskId) {
        return taskId != null ? results.get(taskId) : null;
    }

    public List<Task> getTasksForClient(String clientId) {
        List<String> ids = clientTasks.get(clientId);
        if (ids == null) {
            return List.of();
        }
        List<Task> list = new ArrayList<>(ids.size());
        for (String id : ids) {
            Task t = allTasks.get(id);
            if (t != null) {
                list.add(t);
            }
        }
        return list;
    }

    public Collection<Task> getAllTasks() {
        return new ArrayList<>(allTasks.values());
    }

    public int getPendingCount() {
        return pendingQueue.size();
    }

    public int getTotalCount() {
        return allTasks.size();
    }
}
