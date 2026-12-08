package worker;

import common.Task;
import common.TaskResult;
import tasks.FactorialTask;
import tasks.MatrixMultiplicationTask;
import tasks.PrimeNumberTask;
import tasks.SortingTask;
import tasks.WordCountTask;

/**
 * Executes assigned computational tasks on a worker node and produces TaskResult instances.
 */
public class TaskExecutor {

    public TaskResult execute(Task task, String workerId) {
        long startNanos = System.nanoTime();
        try {
            // Optional simulated execution delay for testing concurrency and failover
            String delayStr = task.getParameter("delayMs");
            if (delayStr != null && !delayStr.isEmpty()) {
                long delayMs = Long.parseLong(delayStr.trim());
                if (delayMs > 0) {
                    Thread.sleep(Math.min(delayMs, 60_000L));
                }
            }

            String output = switch (task.getTaskType()) {
                case PRIME_GENERATION -> {
                    long start = parseRequiredLong(task, "start");
                    long end = parseRequiredLong(task, "end");
                    yield PrimeNumberTask.execute(start, end);
                }
                case FACTORIAL -> {
                    int n = parseRequiredInt(task, "n");
                    yield FactorialTask.execute(n);
                }
                case ARRAY_SORTING -> {
                    String numbers = task.getParameter("numbers");
                    yield SortingTask.execute(numbers);
                }
                case MATRIX_MULTIPLICATION -> {
                    String matrixA = task.getParameter("matrixA");
                    String matrixB = task.getParameter("matrixB");
                    yield MatrixMultiplicationTask.execute(matrixA, matrixB);
                }
                case WORD_COUNT -> {
                    String text = task.getParameter("text");
                    yield WordCountTask.execute(text);
                }
            };

            long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
            return TaskResult.success(task.getTaskId(), workerId, task.getClientId(), output, elapsedMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
            return TaskResult.failure(task.getTaskId(), workerId, task.getClientId(),
                    "Task execution interrupted", elapsedMs);
        } catch (Exception e) {
            long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
            return TaskResult.failure(task.getTaskId(), workerId, task.getClientId(),
                    e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName(), elapsedMs);
        }
    }

    private long parseRequiredLong(Task task, String key) {
        String val = task.getParameter(key);
        if (val == null || val.trim().isEmpty()) {
            throw new IllegalArgumentException("Missing required parameter: " + key);
        }
        try {
            return Long.parseLong(val.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for '" + key + "': " + val);
        }
    }

    private int parseRequiredInt(Task task, String key) {
        String val = task.getParameter(key);
        if (val == null || val.trim().isEmpty()) {
            throw new IllegalArgumentException("Missing required parameter: " + key);
        }
        try {
            return Integer.parseInt(val.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for '" + key + "': " + val);
        }
    }
}
