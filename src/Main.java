import client.Client;
import common.Task.TaskType;
import common.TaskResult;
import gui.ClientGUI;
import gui.LauncherGUI;
import gui.ServerDashboard;
import gui.WorkerGUI;
import server.LoadBalancer.Algorithm;
import server.Server;
import worker.Worker;

import javax.swing.JFrame;
import javax.swing.SwingUtilities;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Unified entry point for starting the Distributed Task Scheduling System
 * in Server, Worker, Client, GUI, or Benchmark comparison mode.
 */
public class Main {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }

        String mode = args[0].toLowerCase();
        String[] subArgs = Arrays.copyOfRange(args, 1, args.length);

        switch (mode) {
            case "server" -> Server.main(subArgs);
            case "worker" -> Worker.main(subArgs);
            case "client" -> Client.main(subArgs);
            case "gui" -> LauncherGUI.main(subArgs);
            case "demo" -> launchFullGuiDemo(subArgs);
            case "benchmark" -> runComparisonBenchmark(subArgs);
            default -> {
                System.err.println("Unknown mode: " + args[0]);
                printUsage();
            }
        }
    }

    private static void runComparisonBenchmark(String[] args) throws Exception {
        int taskCount = args.length > 0 ? Integer.parseInt(args[0]) : 18;
        System.out.println("Running scheduling algorithm comparison benchmark (" + taskCount + " tasks, 3 workers)...");

        Server server = new Server(0, Algorithm.ROUND_ROBIN, 10_000L, 3_000L);
        server.startAcceptingAsync();
        int port = server.getActualPort();

        List<Worker> workers = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            Worker w = new Worker("localhost", port, "bench-worker-" + i, 2, 2000L);
            w.startAsync();
            workers.add(w);
        }

        // Wait until all 3 workers register
        long deadline = System.currentTimeMillis() + 5000L;
        while (server.getWorkerManager().getActiveWorkerCount() < 3 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }

        Client client = new Client("localhost", port, false);
        client.connect();

        runWorkload(client, taskCount);
        System.out.println("\n--- ROUND ROBIN REPORT ---");
        System.out.println(server.getPerformanceMonitor().formatPerformanceReport(
                server.getWorkerManager().getAllWorkers(), Algorithm.ROUND_ROBIN));
        server.getPerformanceMonitor().captureAndResetWorkload(
                Algorithm.ROUND_ROBIN.getDisplayName(), server.getWorkerManager().getAllWorkers());

        server.setSchedulingAlgorithm(Algorithm.LEAST_LOADED);
        runWorkload(client, taskCount);
        System.out.println("\n--- LEAST LOADED REPORT ---");
        System.out.println(server.getPerformanceMonitor().formatPerformanceReport(
                server.getWorkerManager().getAllWorkers(), Algorithm.LEAST_LOADED));
        server.getPerformanceMonitor().captureAndResetWorkload(
                Algorithm.LEAST_LOADED.getDisplayName(), server.getWorkerManager().getAllWorkers());

        System.out.println("\n" + server.getPerformanceMonitor().formatComparisonReport());

        client.disconnect();
        workers.forEach(Worker::stop);
        server.stop();
    }

    private static void runWorkload(Client client, int taskCount) throws Exception {
        List<String> taskIds = new ArrayList<>(taskCount);
        for (int i = 0; i < taskCount; i++) {
            // Mix light and heavier tasks to highlight load balancing differences
            String delay = (i % 3 == 0) ? "120" : "30";
            var task = switch (i % 5) {
                case 0 -> client.submitTask(TaskType.PRIME_GENERATION,
                        Map.of("start", "1", "end", "5000", "delayMs", delay));
                case 1 -> client.submitTask(TaskType.FACTORIAL,
                        Map.of("n", "40", "delayMs", delay));
                case 2 -> client.submitTask(TaskType.ARRAY_SORTING,
                        Map.of("numbers", "42, 7, 19, 3, 99, 15, 8", "delayMs", delay));
                case 3 -> client.submitTask(TaskType.MATRIX_MULTIPLICATION,
                        Map.of("matrixA", "1,2,3;4,5,6", "matrixB", "7,8;9,10;11,12", "delayMs", delay));
                default -> client.submitTask(TaskType.WORD_COUNT,
                        Map.of("text", "distributed task scheduling with tcp sockets in java", "delayMs", delay));
            };
            taskIds.add(task.getTaskId());
        }

        for (String id : taskIds) {
            TaskResult res = client.awaitResult(id, 30_000L);
            if (!res.isSuccess()) {
                throw new IllegalStateException("Benchmark task failed: " + res.getErrorMessage());
            }
        }
    }

    private static void launchFullGuiDemo(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        SwingUtilities.invokeLater(() -> {
            try {
                ServerDashboard serverDash = new ServerDashboard(port);
                serverDash.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
                serverDash.setLocation(20, 20);
                serverDash.setVisible(true);

                int actualPort = serverDash.getServerPort();
                WorkerGUI w1 = new WorkerGUI("localhost", actualPort, "worker-1", 2);
                w1.setLocation(1060, 20);
                w1.setVisible(true);

                WorkerGUI w2 = new WorkerGUI("localhost", actualPort, "worker-2", 2);
                w2.setLocation(1060, 460);
                w2.setVisible(true);

                ClientGUI clientGui = new ClientGUI("localhost", actualPort);
                clientGui.setLocation(120, 140);
                clientGui.setVisible(true);
            } catch (Exception e) {
                System.err.println("Failed to launch GUI demo: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void printUsage() {
        System.out.println("Distributed Task Scheduling & Load Balancing System");
        System.out.println("Usage:");
        System.out.println("  java -cp out Main server [port=9090] [algorithm=round_robin|least_loaded|priority] [heartbeatTimeoutMs=10000]");
        System.out.println("  java -cp out Main worker [host=localhost] [port=9090] [name] [maxConcurrentTasks=2]");
        System.out.println("  java -cp out Main client [host=localhost] [port=9090]");
        System.out.println("  java -cp out Main gui");
        System.out.println("  java -cp out Main demo [port=9090]");
        System.out.println("  java -cp out Main benchmark [taskCount=18]");
    }
}
