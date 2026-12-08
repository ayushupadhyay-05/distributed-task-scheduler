package gui;

import common.Task;
import server.LoadBalancer.Algorithm;
import server.PerformanceMonitor;
import server.Server;
import server.WorkerManager.WorkerInfo;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSplitPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.io.IOException;
import java.util.Collection;

/**
 * Swing dashboard displaying live server state: connected clients, workers,
 * pending/active/completed tasks, scheduling algorithm controls, and performance metrics.
 */
public class ServerDashboard extends JFrame {

    private final Server server;
    private final JLabel statsLabel = new JLabel("Initializing...");
    private final JComboBox<Algorithm> algoCombo = new JComboBox<>(Algorithm.values());

    private final DefaultTableModel workerModel = new DefaultTableModel(
            new Object[]{"Worker ID", "Name", "Status", "Active/Cap", "Completed", "Failed", "Heartbeat Age (ms)"}, 0) {
        @Override public boolean isCellEditable(int row, int col) { return false; }
    };
    private final DefaultTableModel taskModel = new DefaultTableModel(
            new Object[]{"Task ID", "Type", "Client", "Priority", "Status", "Worker", "Attempts"}, 0) {
        @Override public boolean isCellEditable(int row, int col) { return false; }
    };
    private final JTextArea logArea = new JTextArea();
    private final Timer refreshTimer;

    public ServerDashboard(int port) throws IOException {
        super("Distributed Task Scheduler - Server Dashboard");
        this.server = new Server(port);
        buildUI();

        server.setListener(new Server.ServerListener() {
            @Override
            public void onLog(String message) {
                SwingUtilities.invokeLater(() -> {
                    logArea.append(message + "\n");
                    logArea.setCaretPosition(logArea.getDocument().getLength());
                });
            }

            @Override
            public void onStateChanged() {
                SwingUtilities.invokeLater(() -> refreshTables());
            }
        });

        server.startAcceptingAsync();
        setTitle("Server Dashboard (Port " + server.getActualPort() + ")");

        this.refreshTimer = new Timer(1000, e -> refreshTables());
        this.refreshTimer.start();

        addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosing(java.awt.event.WindowEvent e) {
                refreshTimer.stop();
                server.stop();
            }
        });
    }

    private void buildUI() {
        setSize(1020, 680);
        setLocationRelativeTo(null);
        setLayout(new BorderLayout(8, 8));

        JPanel topBar = new JPanel(new BorderLayout(8, 8));
        topBar.setBorder(BorderFactory.createEmptyBorder(8, 10, 4, 10));
        statsLabel.setFont(new Font(Font.SANS_SERIF, Font.BOLD, 13));
        topBar.add(statsLabel, BorderLayout.CENTER);

        JPanel controls = new JPanel(new FlowLayout(FlowLayout.RIGHT, 8, 0));
        controls.add(new JLabel("Algorithm:"));
        algoCombo.setSelectedItem(server.getLoadBalancer().getAlgorithm());
        algoCombo.addActionListener(e -> server.setSchedulingAlgorithm((Algorithm) algoCombo.getSelectedItem()));
        controls.add(algoCombo);

        JButton reportBtn = new JButton("Performance Report");
        reportBtn.addActionListener(e -> {
            String report = server.getPerformanceMonitor().formatPerformanceReport(
                    server.getWorkerManager().getAllWorkers(),
                    server.getLoadBalancer().getAlgorithm());
            JTextArea area = new JTextArea(report, 18, 50);
            area.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
            area.setEditable(false);
            JOptionPane.showMessageDialog(this, new JScrollPane(area), "Performance Report",
                    JOptionPane.INFORMATION_MESSAGE);
        });
        controls.add(reportBtn);
        topBar.add(controls, BorderLayout.EAST);
        add(topBar, BorderLayout.NORTH);

        JPanel tablesPanel = new JPanel(new GridLayout(2, 1, 8, 8));
        tablesPanel.setBorder(BorderFactory.createEmptyBorder(0, 10, 0, 10));

        JTable workerTable = new JTable(workerModel);
        JScrollPane workerScroll = new JScrollPane(workerTable);
        workerScroll.setBorder(BorderFactory.createTitledBorder("Registered Workers"));
        tablesPanel.add(workerScroll);

        JTable taskTable = new JTable(taskModel);
        JScrollPane taskScroll = new JScrollPane(taskTable);
        taskScroll.setBorder(BorderFactory.createTitledBorder("Tasks"));
        tablesPanel.add(taskScroll);

        logArea.setEditable(false);
        logArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        JScrollPane logScroll = new JScrollPane(logArea);
        logScroll.setBorder(BorderFactory.createTitledBorder("Server Event Log"));

        JSplitPane splitPane = new JSplitPane(JSplitPane.VERTICAL_SPLIT, tablesPanel, logScroll);
        splitPane.setResizeWeight(0.68);
        add(splitPane, BorderLayout.CENTER);
    }

    private void refreshTables() {
        long now = System.currentTimeMillis();
        Collection<WorkerInfo> workers = server.getWorkerManager().getAllWorkers();
        workerModel.setRowCount(0);
        for (WorkerInfo w : workers) {
            workerModel.addRow(new Object[]{
                    w.getWorkerId(),
                    w.getWorkerName(),
                    w.getStatus(),
                    w.getActiveTasks() + " / " + w.getMaxConcurrentTasks(),
                    w.getCompletedTasks(),
                    w.getFailedTasks(),
                    Math.max(0, now - w.getLastHeartbeat())
            });
        }

        Collection<Task> tasks = server.getTaskManager().getAllTasks();
        taskModel.setRowCount(0);
        for (Task t : tasks) {
            taskModel.addRow(new Object[]{
                    t.getTaskId(),
                    t.getTaskType().name(),
                    t.getClientId(),
                    t.getPriority(),
                    t.getStatus(),
                    t.getAssignedWorkerId() != null ? t.getAssignedWorkerId() : "-",
                    t.getAttemptCount()
            });
        }

        PerformanceMonitor pm = server.getPerformanceMonitor();
        statsLabel.setText(String.format(
                "Clients: %d  |  Workers Alive: %d/%d  |  Pending: %d  |  Completed: %d  |  Failed: %d  |  Reassigned: %d  |  Avg Time: %.1f ms",
                server.getConnectedClients().size(),
                server.getWorkerManager().getActiveWorkerCount(),
                workers.size(),
                server.getTaskManager().getPendingCount(),
                pm.getCompletedTasks(),
                pm.getFailedTasks(),
                pm.getReassignedTasks(),
                pm.getAverageExecutionTimeMs()));
    }

    public int getServerPort() {
        return server.getActualPort();
    }
}
