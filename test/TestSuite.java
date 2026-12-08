
import client.Client;
import common.Message;
import common.MessageType;
import common.Task;
import common.Task.TaskType;
import common.TaskResult;
import common.TaskStatus;
import common.WorkerStatus;
import server.LoadBalancer.Algorithm;
import server.Server;
import server.TaskManager.ResultOutcome;
import tasks.FactorialTask;
import tasks.MatrixMultiplicationTask;
import tasks.PrimeNumberTask;
import tasks.SortingTask;
import tasks.WordCountTask;
import worker.Worker;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Comprehensive unit and integration test suite covering all phases of the
 * Distributed Task Scheduling and Load Balancing System.
 */
public class TestSuite {

    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) {
        runTest("Protocol JSON & Length-Prefixed Framing", TestSuite::testProtocolFraming);
        runTest("Computational Tasks & Validation", TestSuite::testComputationalTasks);
        runTest("Worker Registration & Unique IDs", TestSuite::testWorkerRegistration);
        runTest("Centralized Queue Before Workers Connect", TestSuite::testQueueBeforeWorkers);
        runTest("Concurrent Multi-Client & Multi-Worker Execution", TestSuite::testConcurrentExecution);
        runTest("Round Robin & Least Loaded Scheduling", TestSuite::testSchedulingAlgorithms);
        runTest("Socket Crash & Automatic Task Reallocation", TestSuite::testFaultToleranceAndReallocation);
        runTest("Heartbeat Timeout Detection", TestSuite::testHeartbeatTimeoutDetection);
        runTest("Duplicate Result Suppression", TestSuite::testDuplicateResultSuppression);
        runTest("Performance Monitoring & Comparison", TestSuite::testPerformanceMonitor);

        System.out.println("\n==========================================");
        System.out.printf("TEST SUMMARY: %d passed, %d failed%n", passed, failed);
        System.out.println("==========================================");
        if (failed > 0) {
            System.exit(1);
        }
    }

    @FunctionalInterface
    interface TestCase {
        void run() throws Exception;
    }

    private static void runTest(String name, TestCase test) {
        try {
            test.run();
            passed++;
            System.out.println("[PASS] " + name);
        } catch (Throwable t) {
            failed++;
            System.err.println("[FAIL] " + name + " -> " + t.getMessage());
            t.printStackTrace(System.err);
        }
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond)
            throw new AssertionError(msg);
    }

    private static void assertEquals(Object expected, Object actual, String msg) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(msg + " | expected=" + expected + ", actual=" + actual);
        }
    }

    private static void testProtocolFraming() throws Exception {
        Message original = new Message(MessageType.SUBMIT_TASK, "CLIENT-1", "corr-123",
                1700000000000L, Map.of("text", "Hello \"World\"\nLine2\\slash\t\u00e9", "n", "42"));

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            original.writeTo(dos);
            original.writeTo(dos);
        }

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
        Message decoded1 = Message.readFrom(dis);
        Message decoded2 = Message.readFrom(dis);
        Message eof = Message.readFrom(dis);

        assertTrue(decoded1 != null && decoded2 != null, "Both frames must decode");
        assertTrue(eof == null, "EOF should return null");
        assertEquals(MessageType.SUBMIT_TASK, decoded1.getType(), "MessageType mismatch");
        assertEquals("CLIENT-1", decoded1.getSenderId(), "SenderId mismatch");
        assertEquals("corr-123", decoded1.getCorrelationId(), "CorrelationId mismatch");
        assertEquals("Hello \"World\"\nLine2\\slash\t\u00e9", decoded1.get("text"), "Escaped text mismatch");
    }

    private static void testComputationalTasks() {
        String primes = PrimeNumberTask.execute(1, 20);
        assertTrue(primes.contains("Count=8") && primes.contains("2, 3, 5, 7, 11, 13, 17, 19"),
                "Unexpected primes output: " + primes);

        String fact = FactorialTask.execute(20);
        assertEquals("20! = 2432902008176640000", fact, "Unexpected 20! output");
        assertEquals("0! = 1", FactorialTask.execute(0), "Unexpected 0! output");

        String sorted = SortingTask.execute("9, -3, 5, 1, 5");
        assertTrue(sorted.endsWith("[-3, 1, 5, 5, 9]"), "Unexpected sort output: " + sorted);

        String matrix = MatrixMultiplicationTask.execute("1,2,3;4,5,6", "7,8;9,10;11,12");
        assertTrue(matrix.contains("[58, 64] ; [139, 154]"), "Unexpected matrix output: " + matrix);

        String wc = WordCountTask.execute("Hello, world! Hello Java; world.");
        assertTrue(wc.contains("Total words: 5") && wc.contains("hello=2") && wc.contains("world=2"),
                "Unexpected word count: " + wc);

        boolean threw = false;
        try {
            FactorialTask.execute(-1);
        } catch (IllegalArgumentException expected) {
            threw = true;
        }
        assertTrue(threw, "Negative factorial must throw");

        threw = false;
        try {
            MatrixMultiplicationTask.execute("1,2;3,4", "1,2,3;4,5,6;7,8,9");
        } catch (IllegalArgumentException expected) {
            threw = true;
        }
        assertTrue(threw, "Incompatible matrix multiply must throw");
    }

    private static void testWorkerRegistration() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "alpha", 2, 1000L);
            Worker w2 = new Worker("localhost", server.getActualPort(), "beta", 3, 1000L);
            w1.startAsync();
            w2.startAsync();

            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 2, 3000L);
            assertTrue(!w1.getWorkerId().equals(w2.getWorkerId()), "Worker IDs must be unique");
            assertEquals(WorkerStatus.AVAILABLE,
                    server.getWorkerManager().getWorker(w1.getWorkerId()).getStatus(),
                    "Idle worker must be AVAILABLE");

            w1.stop();
            w2.stop();
        } finally {
            server.stop();
        }
    }

    private static void testQueueBeforeWorkers() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Client client = new Client("localhost", server.getActualPort(), false);
            client.connect();

            Task t1 = client.submitTask(TaskType.FACTORIAL, Map.of("n", "10"));
            Task t2 = client.submitTask(TaskType.PRIME_GENERATION, Map.of("start", "1", "end", "10"));
            Thread.sleep(150);
            assertEquals(TaskStatus.PENDING, server.getTaskManager().getTask(t1.getTaskId()).getStatus(),
                    "Task must remain PENDING with no workers");

            Worker worker = new Worker("localhost", server.getActualPort(), "late-worker", 2, 1000L);
            worker.startAsync();

            TaskResult r1 = client.awaitResult(t1.getTaskId(), 5000L);
            TaskResult r2 = client.awaitResult(t2.getTaskId(), 5000L);
            assertTrue(r1.isSuccess() && r1.getOutput().contains("3628800"), "t1 must complete after worker joins");
            assertTrue(r2.isSuccess() && r2.getOutput().contains("Count=4"), "t2 must complete after worker joins");

            client.disconnect();
            worker.stop();
        } finally {
            server.stop();
        }
    }

    private static void testConcurrentExecution() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "w1", 2, 1000L);
            Worker w2 = new Worker("localhost", server.getActualPort(), "w2", 2, 1000L);
            w1.startAsync();
            w2.startAsync();
            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 2, 3000L);

            Client c1 = new Client("localhost", server.getActualPort(), false);
            Client c2 = new Client("localhost", server.getActualPort(), false);
            c1.connect();
            c2.connect();

            Task t1 = c1.submitTask(TaskType.PRIME_GENERATION, Map.of("start", "10", "end", "30"));
            Task t2 = c2.submitTask(TaskType.ARRAY_SORTING, Map.of("numbers", "8, 3, 10, 1"));
            Task t3 = c1.submitTask(TaskType.MATRIX_MULTIPLICATION, Map.of("matrixA", "1,2;3,4", "matrixB", "2,0;1,2"));
            Task t4 = c2.submitTask(TaskType.WORD_COUNT, Map.of("text", "tcp socket tcp"));

            assertTrue(c1.awaitResult(t1.getTaskId(), 5000L).isSuccess(), "c1 t1 failed");
            assertTrue(c2.awaitResult(t2.getTaskId(), 5000L).isSuccess(), "c2 t2 failed");
            assertTrue(c1.awaitResult(t3.getTaskId(), 5000L).getOutput().contains("[4, 4] ; [10, 8]"), "c1 t3 wrong");
            assertTrue(c2.awaitResult(t4.getTaskId(), 5000L).getOutput().contains("tcp=2"), "c2 t4 wrong");

            Message statusReply = c1.queryTaskStatus(t1.getTaskId());
            assertEquals("COMPLETED", statusReply.get("status"), "Status query mismatch");

            Message listReply = c1.queryTaskList();
            assertEquals("2", listReply.get("count"), "c1 should have 2 submitted tasks");

            c1.disconnect();
            c2.disconnect();
            w1.stop();
            w2.stop();
        } finally {
            server.stop();
        }
    }

    private static void testSchedulingAlgorithms() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "w1", 4, 1000L);
            Worker w2 = new Worker("localhost", server.getActualPort(), "w2", 4, 1000L);
            w1.startAsync();
            w2.startAsync();
            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 2, 3000L);

            Client client = new Client("localhost", server.getActualPort(), false);
            client.connect();

            // Round Robin over 6 tasks -> each worker should get 3
            List<Task> rrTasks = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                rrTasks.add(client.submitTask(TaskType.FACTORIAL, Map.of("n", "12", "delayMs", "60")));
            }
            for (Task t : rrTasks) {
                assertTrue(client.awaitResult(t.getTaskId(), 8000L).isSuccess(), "RR task failed");
            }
            int w1Done = server.getWorkerManager().getWorker(w1.getWorkerId()).getCompletedTasks();
            int w2Done = server.getWorkerManager().getWorker(w2.getWorkerId()).getCompletedTasks();
            assertEquals(3, w1Done, "Round Robin should give 3 tasks to w1");
            assertEquals(3, w2Done, "Round Robin should give 3 tasks to w2");

            // Least Loaded: tie-break by lowest active tasks -> give w1 a long task, verify
            // fast tasks go to w2
            server.setSchedulingAlgorithm(Algorithm.LEAST_LOADED);
            Task slowTask = client.submitTask(TaskType.FACTORIAL, Map.of("n", "5", "delayMs", "700"));
            waitUntil(() -> server.getTaskManager().getTask(slowTask.getTaskId()).getAssignedWorkerId() != null, 2000L);
            String busyWorkerId = server.getTaskManager().getTask(slowTask.getTaskId()).getAssignedWorkerId();

            Task fast1 = client.submitTask(TaskType.FACTORIAL, Map.of("n", "5"));
            TaskResult fastRes = client.awaitResult(fast1.getTaskId(), 5000L);
            assertTrue(!busyWorkerId.equals(fastRes.getWorkerId()),
                    "Least Loaded should route fast task to idle worker, not " + busyWorkerId);
            assertTrue(client.awaitResult(slowTask.getTaskId(), 5000L).isSuccess(), "Slow task failed");

            client.disconnect();
            w1.stop();
            w2.stop();
        } finally {
            server.stop();
        }
    }

    private static void testFaultToleranceAndReallocation() throws Exception {
        // Short heartbeat timeout (900ms) for deterministic fast failover test
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 900L, 300L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "fragile-worker", 2, 300L);
            Worker w2 = new Worker("localhost", server.getActualPort(), "backup-worker", 4, 300L);
            w1.startAsync();
            w2.startAsync();
            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 2, 3000L);

            Client client = new Client("localhost", server.getActualPort(), false);
            client.connect();

            List<Task> tasks = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                tasks.add(client.submitTask(TaskType.PRIME_GENERATION,
                        Map.of("start", "1", "end", "100", "delayMs", "400")));
            }

            // Wait until at least one task is assigned to w1, then crash w1 abruptly
            waitUntil(() -> server.getWorkerManager().getWorker(w1.getWorkerId()).getActiveTasks() > 0, 3000L);
            w1.simulateCrash();

            for (Task t : tasks) {
                TaskResult res = client.awaitResult(t.getTaskId(), 8000L);
                assertTrue(res.isSuccess(), "All tasks must finish even after w1 crashed");
            }

            assertTrue(server.getPerformanceMonitor().getReassignedTasks() >= 1,
                    "At least 1 task should have been reassigned after crash");
            WorkerStatus status = server.getWorkerManager().getWorker(w1.getWorkerId()).getStatus();
            assertTrue(status == WorkerStatus.DISCONNECTED || status == WorkerStatus.UNAVAILABLE,
                    "Crashed worker should be marked offline, got " + status);

            client.disconnect();
            w2.stop();
        } finally {
            server.stop();
        }
    }

    private static void testHeartbeatTimeoutDetection() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 700L, 200L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "silent-worker", 2, 200L);
            w1.startAsync();
            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 1, 3000L);

            w1.stopHeartbeatForTest();
            waitUntil(
                    () -> server.getWorkerManager().getWorker(w1.getWorkerId()).getStatus() == WorkerStatus.UNAVAILABLE,
                    3000L);
            assertEquals(WorkerStatus.UNAVAILABLE,
                    server.getWorkerManager().getWorker(w1.getWorkerId()).getStatus(),
                    "Silent worker must be marked UNAVAILABLE after heartbeat timeout");
            w1.stop();
        } finally {
            server.stop();
        }
    }

    private static void testDuplicateResultSuppression() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Task t = new Task(TaskType.FACTORIAL, Map.of("n", "5"));
            t.setClientId("CLIENT-TEST");
            server.getTaskManager().submitTask(t);
            server.getPerformanceMonitor().recordTaskSubmitted();

            TaskResult r1 = TaskResult.success(t.getTaskId(), "WORKER-1", "CLIENT-TEST", "5! = 120", 12L);
            TaskResult r2 = TaskResult.success(t.getTaskId(), "WORKER-2", "CLIENT-TEST", "5! = 120", 15L);

            server.getResultManager().handleWorkerResult("WORKER-1", r1);
            server.getResultManager().handleWorkerResult("WORKER-2", r2);

            assertEquals(1, server.getPerformanceMonitor().getCompletedTasks(),
                    "Completed count must stay 1 on duplicate result");
            assertEquals(1, server.getPerformanceMonitor().getDuplicateResultsSuppressed(),
                    "Duplicate suppression count must be 1");
            assertEquals(ResultOutcome.DUPLICATE_SUPPRESSED,
                    server.getTaskManager().recordResult(r2),
                    "Direct recordResult must also suppress duplicates");
        } finally {
            server.stop();
        }
    }

    private static void testPerformanceMonitor() throws Exception {
        Server server = new Server(0, Algorithm.ROUND_ROBIN, 5000L, 1000L);
        server.startAcceptingAsync();
        try {
            Worker w1 = new Worker("localhost", server.getActualPort(), "perf-w1", 2, 1000L);
            w1.startAsync();
            waitUntil(() -> server.getWorkerManager().getActiveWorkerCount() == 1, 3000L);

            Client client = new Client("localhost", server.getActualPort(), false);
            client.connect();

            Task t = client.submitTask(TaskType.WORD_COUNT, Map.of("text", "one two three", "delayMs", "40"));
            assertTrue(client.awaitResult(t.getTaskId(), 5000L).isSuccess(), "Perf task failed");

            String report = server.getPerformanceMonitor().formatPerformanceReport(
                    server.getWorkerManager().getAllWorkers(), Algorithm.ROUND_ROBIN);
            assertTrue(report.contains("PERFORMANCE REPORT") && report.contains("Completed Tasks: 1"),
                    "Performance report missing expected fields:\n" + report);

            server.getPerformanceMonitor().captureAndResetWorkload(
                    Algorithm.ROUND_ROBIN.getDisplayName(), server.getWorkerManager().getAllWorkers());
            String comp = server.getPerformanceMonitor().formatComparisonReport();
            assertTrue(comp.contains("ROUND ROBIN"), "Comparison report missing snapshot");

            client.disconnect();
            w1.stop();
        } finally {
            server.stop();
        }
    }

    @FunctionalInterface
    interface Condition {
        boolean check();
    }

    private static void waitUntil(Condition condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.check()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for condition after " + timeoutMs + " ms");
            }
            Thread.sleep(25);
        }
    }
}
