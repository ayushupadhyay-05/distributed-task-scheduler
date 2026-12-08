package gui;

import common.Task;
import common.TaskResult;
import worker.Worker;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.io.IOException;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Swing interface for observing a single Worker node's connection status,
 * active workload, completed tasks, and heartbeat activity.
 */
public class WorkerGUI extends JFrame {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final Worker worker;
    private final JLabel idLabel = new JLabel("Worker ID: Connecting...");
    private final JLabel statusLabel = new JLabel("Status: CONNECTING");
    private final JLabel workloadLabel = new JLabel("Active Tasks: 0");
    private final JLabel completedLabel = new JLabel("Completed Tasks: 0");
    private final JLabel heartbeatLabel = new JLabel("Last Heartbeat: -");
    private final JTextArea logArea = new JTextArea();

    public WorkerGUI(String host, int port, String name, int capacity) throws IOException {
        super("Worker Node - " + name);
        this.worker = new Worker(host, port, name, capacity);
        buildUI();

        worker.setListener(new Worker.WorkerListener() {
            @Override
            public void onConnected(String workerId) {
                SwingUtilities.invokeLater(() -> {
                    setTitle("Worker Node - " + workerId);
                    idLabel.setText("Worker ID: " + workerId + " (" + name + ")");
                    statusLabel.setText("Status: CONNECTED (" + host + ":" + port + ")");
                    refreshCounters();
                });
            }

            @Override
            public void onDisconnected(String reason) {
                SwingUtilities.invokeLater(() -> statusLabel.setText("Status: DISCONNECTED (" + reason + ")"));
            }

            @Override
            public void onTaskStarted(Task task) {
                SwingUtilities.invokeLater(() -> refreshCounters());
            }

            @Override
            public void onTaskFinished(Task task, TaskResult result) {
                SwingUtilities.invokeLater(() -> refreshCounters());
            }

            @Override
            public void onHeartbeatSent(long timestamp) {
                SwingUtilities.invokeLater(() ->
                        heartbeatLabel.setText("Last Heartbeat: " + LocalTime.now().format(FMT)));
            }

            @Override
            public void onLog(String message) {
                SwingUtilities.invokeLater(() -> {
                    logArea.append(message + "\n");
                    logArea.setCaretPosition(logArea.getDocument().getLength());
                });
            }
        });

        worker.startAsync();
        addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosing(java.awt.event.WindowEvent e) {
                worker.stop();
            }
        });
    }

    private void buildUI() {
        setSize(540, 420);
        setLocationRelativeTo(null);
        setLayout(new BorderLayout(8, 8));

        JPanel infoPanel = new JPanel(new GridLayout(3, 2, 8, 6));
        infoPanel.setBorder(BorderFactory.createTitledBorder("Worker Status"));
        infoPanel.add(idLabel);
        infoPanel.add(statusLabel);
        infoPanel.add(workloadLabel);
        infoPanel.add(completedLabel);
        infoPanel.add(heartbeatLabel);

        JPanel btnPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT));
        JButton crashBtn = new JButton("Simulate Crash");
        crashBtn.addActionListener(e -> {
            worker.simulateCrash();
            statusLabel.setText("Status: CRASHED (Socket Closed)");
        });
        btnPanel.add(crashBtn);
        infoPanel.add(btnPanel);
        add(infoPanel, BorderLayout.NORTH);

        logArea.setEditable(false);
        logArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        JScrollPane scroll = new JScrollPane(logArea);
        scroll.setBorder(BorderFactory.createTitledBorder("Execution Log"));
        add(scroll, BorderLayout.CENTER);
    }

    private void refreshCounters() {
        workloadLabel.setText("Active Tasks: " + worker.getActiveTaskCount()
                + " / " + worker.getMaxConcurrentTasks());
        completedLabel.setText("Completed Tasks: " + worker.getCompletedTaskCount());
    }
}
