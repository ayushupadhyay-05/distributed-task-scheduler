package client;

import common.Message;
import common.Task;
import common.Task.TaskType;
import common.TaskResult;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Interactive command-line interface allowing a client user to submit
 * computational tasks, inspect statuses, and view previously submitted tasks.
 */
public class TaskSubmission {

    private final Client client;
    private final BufferedReader reader;

    public TaskSubmission(Client client) {
        this.client = client;
        this.reader = new BufferedReader(new InputStreamReader(System.in));
    }

    public void runMenu() {
        try {
            while (client.isConnected()) {
                printMenu();
                String choice = reader.readLine();
                if (choice == null) {
                    break;
                }
                choice = choice.trim();
                switch (choice) {
                    case "1" -> submitPrimeTask();
                    case "2" -> submitFactorialTask();
                    case "3" -> submitSortingTask();
                    case "4" -> submitMatrixTask();
                    case "5" -> submitWordCountTask();
                    case "6" -> checkTaskStatus();
                    case "7" -> viewSubmittedTasks();
                    case "8" -> {
                        System.out.println("Exiting client...");
                        client.disconnect();
                        return;
                    }
                    default -> System.out.println("Invalid choice. Please enter 1-8.");
                }
            }
        } catch (IOException e) {
            System.err.println("Input error: " + e.getMessage());
        }
    }

    private void printMenu() {
        System.out.println();
        System.out.println("========================================");
        System.out.println("       DISTRIBUTED TASK SCHEDULER");
        System.out.println("========================================");
        System.out.println();
        System.out.println("1. Prime Number Generation");
        System.out.println("2. Factorial Calculation");
        System.out.println("3. Array Sorting");
        System.out.println("4. Matrix Multiplication");
        System.out.println("5. Word Count");
        System.out.println("6. Check Task Status");
        System.out.println("7. View Submitted Tasks");
        System.out.println("8. Exit");
        System.out.println();
        System.out.print("Enter your choice: ");
    }

    private void submitPrimeTask() throws IOException {
        System.out.print("Enter start number: ");
        String start = readRequiredLine();
        if (start == null) return;

        System.out.print("Enter end number: ");
        String end = readRequiredLine();
        if (end == null) return;

        int priority = readPriority();
        Map<String, String> params = new LinkedHashMap<>();
        params.put("start", start);
        params.put("end", end);
        submitAndPrint(TaskType.PRIME_GENERATION, params, priority);
    }

    private void submitFactorialTask() throws IOException {
        System.out.print("Enter non-negative integer n: ");
        String n = readRequiredLine();
        if (n == null) return;

        int priority = readPriority();
        Map<String, String> params = new LinkedHashMap<>();
        params.put("n", n);
        submitAndPrint(TaskType.FACTORIAL, params, priority);
    }

    private void submitSortingTask() throws IOException {
        System.out.print("Enter integers separated by spaces or commas: ");
        String numbers = readRequiredLine();
        if (numbers == null) return;

        int priority = readPriority();
        Map<String, String> params = new LinkedHashMap<>();
        params.put("numbers", numbers);
        submitAndPrint(TaskType.ARRAY_SORTING, params, priority);
    }

    private void submitMatrixTask() throws IOException {
        System.out.println("Enter Matrix A (rows separated by ';', columns by ',' - e.g. 1,2,3;4,5,6):");
        System.out.print("Matrix A: ");
        String matrixA = readRequiredLine();
        if (matrixA == null) return;

        System.out.println("Enter Matrix B (rows separated by ';', columns by ',' - e.g. 7,8;9,10;11,12):");
        System.out.print("Matrix B: ");
        String matrixB = readRequiredLine();
        if (matrixB == null) return;

        int priority = readPriority();
        Map<String, String> params = new LinkedHashMap<>();
        params.put("matrixA", matrixA);
        params.put("matrixB", matrixB);
        submitAndPrint(TaskType.MATRIX_MULTIPLICATION, params, priority);
    }

    private void submitWordCountTask() throws IOException {
        System.out.print("Enter text string: ");
        String text = reader.readLine();
        if (text == null) return;

        int priority = readPriority();
        Map<String, String> params = new LinkedHashMap<>();
        params.put("text", text);
        submitAndPrint(TaskType.WORD_COUNT, params, priority);
    }

    private void submitAndPrint(TaskType type, Map<String, String> params, int priority) {
        try {
            Task submitted = client.submitTask(type, params, priority);
            System.out.println("Task submitted successfully! Task ID: " + submitted.getTaskId()
                    + " | Status: " + submitted.getStatus());
        } catch (Exception e) {
            System.out.println("Failed to submit task: " + e.getMessage());
        }
    }

    private void checkTaskStatus() throws IOException {
        System.out.print("Enter Task ID: ");
        String taskId = readRequiredLine();
        if (taskId == null) return;

        try {
            Message reply = client.queryTaskStatus(taskId);
            if (!"true".equals(reply.get("found"))) {
                System.out.println("Task not found: " + taskId);
                return;
            }
            System.out.println("----------------------------------------");
            System.out.println("Task ID: " + reply.get("taskId"));
            System.out.println("Type: " + reply.get("taskType"));
            System.out.println("Status: " + reply.get("status"));
            System.out.println("Assigned Worker: " + reply.getOrDefault("assignedWorkerId", "N/A"));
            if (reply.getPayload().containsKey("success")) {
                boolean ok = Boolean.parseBoolean(reply.get("success"));
                System.out.println("Execution Time: " + reply.get("executionTimeMs") + " ms");
                if (ok) {
                    System.out.println("Result: " + reply.get("output"));
                } else {
                    System.out.println("Error: " + reply.get("errorMessage"));
                }
            }
            System.out.println("----------------------------------------");
        } catch (Exception e) {
            System.out.println("Failed to query status: " + e.getMessage());
        }
    }

    private void viewSubmittedTasks() {
        try {
            Message reply = client.queryTaskList();
            int count = Integer.parseInt(reply.getOrDefault("count", "0"));
            if (count == 0) {
                System.out.println("No tasks submitted in this session.");
                return;
            }
            System.out.println("----------------------------------------");
            System.out.println("Submitted Tasks (" + count + "):");
            for (int i = 0; i < count; i++) {
                String prefix = "task." + i + ".";
                String id = reply.get(prefix + "taskId");
                String type = reply.get(prefix + "taskType");
                String status = reply.get(prefix + "status");
                String worker = reply.getOrDefault(prefix + "assignedWorkerId", "-");
                String out = reply.get(prefix + "output");
                System.out.printf("  %s | %-21s | %-10s | Worker=%s%n", id, type, status, worker);
                if (out != null && !out.isEmpty()) {
                    System.out.println("      -> " + out);
                }
            }
            System.out.println("----------------------------------------");
        } catch (Exception e) {
            System.out.println("Failed to fetch task list: " + e.getMessage());
        }
    }

    private String readRequiredLine() throws IOException {
        String line = reader.readLine();
        if (line == null || line.trim().isEmpty()) {
            System.out.println("Input cannot be empty.");
            return null;
        }
        return line.trim();
    }

    private int readPriority() throws IOException {
        System.out.print("Priority (0=normal, higher=more urgent, Enter for 0): ");
        String line = reader.readLine();
        if (line == null || line.trim().isEmpty()) {
            return 0;
        }
        try {
            return Integer.parseInt(line.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    public void printAsyncResult(TaskResult result) {
        System.out.println();
        System.out.println(">>> [RESULT RECEIVED] Task " + result.getTaskId()
                + " (Worker=" + result.getWorkerId()
                + ", Time=" + result.getExecutionTimeMs() + "ms): "
                + (result.isSuccess() ? result.getOutput() : "FAILED - " + result.getErrorMessage()));
    }
}
