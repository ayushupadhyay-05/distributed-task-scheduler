package server;

import common.Message;
import common.MessageType;
import common.Task;
import common.TaskStatus;
import common.WorkerStatus;
import server.WorkerManager.WorkerInfo;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Background coordinator that pulls pending tasks from TaskManager and allocates
 * them to eligible workers chosen by LoadBalancer.
 */
public class TaskScheduler {

    private final Server server;
    private final TaskManager taskManager;
    private final WorkerManager workerManager;
    private final LoadBalancer loadBalancer;
    private final PerformanceMonitor performanceMonitor;

    private final ReentrantLock availabilityLock = new ReentrantLock();
    private final Condition workerAvailable = availabilityLock.newCondition();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread schedulerThread;

    public TaskScheduler(Server server, TaskManager taskManager, WorkerManager workerManager,
                         LoadBalancer loadBalancer, PerformanceMonitor performanceMonitor) {
        this.server = server;
        this.taskManager = taskManager;
        this.workerManager = workerManager;
        this.loadBalancer = loadBalancer;
        this.performanceMonitor = performanceMonitor;
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            schedulerThread = new Thread(this::scheduleLoop, "TaskScheduler");
            schedulerThread.setDaemon(true);
            schedulerThread.start();
        }
    }

    public void signalWorkerAvailable() {
        availabilityLock.lock();
        try {
            workerAvailable.signalAll();
        } finally {
            availabilityLock.unlock();
        }
    }

    private void scheduleLoop() {
        while (running.get()) {
            try {
                Task task = taskManager.takeNextPendingTask();
                dispatchTask(task);
            } catch (InterruptedException e) {
                if (!running.get()) {
                    break;
                }
            }
        }
    }

    private void dispatchTask(Task task) throws InterruptedException {
        while (running.get()) {
            synchronized (task) {
                if (task.getStatus() == TaskStatus.COMPLETED || task.getStatus() == TaskStatus.FAILED) {
                    return;
                }
            }

            List<WorkerInfo> eligible = workerManager.getEligibleWorkers();
            if (eligible.isEmpty()) {
                waitForWorker();
                continue;
            }

            WorkerInfo selected = loadBalancer.selectWorker(eligible);
            if (selected == null || !selected.tryReserveSlot(task.getTaskId())) {
                continue;
            }

            synchronized (task) {
                if (task.getStatus() == TaskStatus.COMPLETED || task.getStatus() == TaskStatus.FAILED) {
                    selected.releaseTaskSlot(task.getTaskId(), false, false, 0);
                    return;
                }
                task.incrementAttemptCount();
                task.setAssignedWorkerId(selected.getWorkerId());
                task.setAssignedAt(System.currentTimeMillis());
                if (task.getAttemptCount() == 1) {
                    task.setStatus(TaskStatus.ASSIGNED);
                } else {
                    task.setStatus(TaskStatus.REASSIGNED);
                }
            }

            taskManager.recordAssignment(task.getTaskId(), selected.getWorkerId());
            performanceMonitor.recordTaskAssigned(selected.getWorkerId());

            try {
                Message assignMsg = new Message(MessageType.TASK_ASSIGNED, "SERVER", task.toMap());
                selected.getHandler().sendMessage(assignMsg);
                server.log("Assigned task " + task.getTaskId() + " (" + task.getTaskType()
                        + ", attempt #" + task.getAttemptCount() + ") -> " + selected.getWorkerId()
                        + " via " + loadBalancer.getAlgorithm().getDisplayName());
                server.notifyStateChanged();
                return;
            } catch (IOException e) {
                server.log("Failed to dispatch task " + task.getTaskId()
                        + " to " + selected.getWorkerId() + ": " + e.getMessage());
                selected.releaseTaskSlot(task.getTaskId(), false, false, 0);
                server.handleWorkerDisconnect(selected.getWorkerId(), WorkerStatus.UNAVAILABLE);
                // Task will be re-queued if needed, or we continue the loop to assign it now
                if (task.getStatus() == TaskStatus.REASSIGNED) {
                    // Re-queued by handleWorkerDisconnect if it was still in assignedTaskIds,
                    // otherwise re-dispatch directly in next iteration
                    return;
                }
            }
        }
    }

    private void waitForWorker() throws InterruptedException {
        availabilityLock.lock();
        try {
            workerAvailable.await(300, TimeUnit.MILLISECONDS);
        } finally {
            availabilityLock.unlock();
        }
    }

    public void stop() {
        running.set(false);
        if (schedulerThread != null) {
            schedulerThread.interrupt();
        }
        signalWorkerAvailable();
    }
}
