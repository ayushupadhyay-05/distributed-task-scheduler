package gui;

import client.Client;
import common.Task;
import common.Task.TaskType;
import common.TaskResult;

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
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Swing client GUI for connecting to the central server, submitting tasks,
 * tracking status, and viewing results.
 */
public class ClientGUI extends JFrame {

    private final Client client;
    private final JLabel statusLabel = new JLabel("Connecting...");
    private final JComboBox<TaskType> taskTypeCombo = new JComboBox<>(TaskType.values());
    private final JTextField param1Field = new JTextField(26);
    private final JTextField param2Field = new JTextField(26);
    private final JLabel param1Label = new JLabel("Start:");
    private final JLabel param2Label = new JLabel("End:");
    private final JTextField priorityField = new JTextField("0", 5);

    private final DefaultTableModel taskModel = new DefaultTableModel(
            new Object[]{"Task ID", "Type", "Status", "Worker", "Output"}, 0) {
        @Override public boolean isCellEditable(int row, int col) { return false; }
    };
    private final JTextArea resultLogArea = new JTextArea();

    public ClientGUI(String host, int port) throws IOException {
        super("Distributed Task Scheduler - Client");
        this.client = new Client(host, port, false);
        buildUI();

        client.setListener(new Client.ClientListener() {
            @Override
            public void onConnected(String clientId) {
                SwingUtilities.invokeLater(() -> {
                    statusLabel.setText("Connected as " + clientId + " (" + host + ":" + port + ")");
                    setTitle("Client - " + clientId);
                });
            }

            @Override
            public void onTaskSubmitted(Task task) {
                SwingUtilities.invokeLater(() -> refreshTaskTable());
            }

            @Override
            public void onResultReceived(TaskResult result) {
                SwingUtilities.invokeLater(() -> {
                    refreshTaskTable();
                    resultLogArea.append(String.format("[%s] Worker=%s | %s (%d ms)%n",
                            result.getTaskId(), result.getWorkerId(),
                            result.isSuccess() ? result.getOutput() : "ERROR: " + result.getErrorMessage(),
                            result.getExecutionTimeMs()));
                });
            }

            @Override
            public void onDisconnected(String reason) {
                SwingUtilities.invokeLater(() -> statusLabel.setText("Disconnected: " + reason));
            }
        });

        client.connect();
        addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosing(java.awt.event.WindowEvent e) {
                client.disconnect();
            }
        });
    }

    private void buildUI() {
        setSize(820, 560);
        setLocationRelativeTo(null);
        setLayout(new BorderLayout(8, 8));

        JPanel formPanel = new JPanel(new GridBagLayout());
        formPanel.setBorder(BorderFactory.createTitledBorder("Submit Computational Task"));
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(4, 6, 4, 6);
        gbc.anchor = GridBagConstraints.WEST;

        gbc.gridx = 0; gbc.gridy = 0;
        formPanel.add(new JLabel("Connection:"), gbc);
        gbc.gridx = 1; gbc.gridwidth = 3;
        formPanel.add(statusLabel, gbc);

        gbc.gridwidth = 1;
        gbc.gridx = 0; gbc.gridy = 1;
        formPanel.add(new JLabel("Task Type:"), gbc);
        gbc.gridx = 1;
        formPanel.add(taskTypeCombo, gbc);
        gbc.gridx = 2;
        formPanel.add(new JLabel("Priority:"), gbc);
        gbc.gridx = 3;
        formPanel.add(priorityField, gbc);

        gbc.gridx = 0; gbc.gridy = 2;
        formPanel.add(param1Label, gbc);
        gbc.gridx = 1; gbc.gridwidth = 3;
        formPanel.add(param1Field, gbc);

        gbc.gridwidth = 1;
        gbc.gridx = 0; gbc.gridy = 3;
        formPanel.add(param2Label, gbc);
        gbc.gridx = 1; gbc.gridwidth = 3;
        formPanel.add(param2Field, gbc);

        JPanel btnPanel = new JPanel(new FlowLayout(FlowLayout.LEFT));
        JButton submitBtn = new JButton("Submit Task");
        submitBtn.addActionListener(e -> submitSelectedTask());
        btnPanel.add(submitBtn);
        gbc.gridx = 1; gbc.gridy = 4; gbc.gridwidth = 3;
        formPanel.add(btnPanel, gbc);

        taskTypeCombo.addActionListener(e -> updateInputFields());
        updateInputFields();
        add(formPanel, BorderLayout.NORTH);

        JTable table = new JTable(taskModel);
        JScrollPane tableScroll = new JScrollPane(table);
        tableScroll.setBorder(BorderFactory.createTitledBorder("Submitted Tasks"));

        resultLogArea.setEditable(false);
        resultLogArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        JScrollPane logScroll = new JScrollPane(resultLogArea);
        logScroll.setBorder(BorderFactory.createTitledBorder("Results"));

        JSplitPane split = new JSplitPane(JSplitPane.VERTICAL_SPLIT, tableScroll, logScroll);
        split.setResizeWeight(0.55);
        add(split, BorderLayout.CENTER);
    }

    private void updateInputFields() {
        TaskType selected = (TaskType) taskTypeCombo.getSelectedItem();
        if (selected == null) return;
        switch (selected) {
            case PRIME_GENERATION -> {
                param1Label.setText("Start:");
                param1Field.setText("1");
                param2Label.setText("End:");
                param2Field.setText("100");
                param2Label.setVisible(true);
                param2Field.setVisible(true);
            }
            case FACTORIAL -> {
                param1Label.setText("Integer n:");
                param1Field.setText("25");
                param2Label.setVisible(false);
                param2Field.setVisible(false);
            }
            case ARRAY_SORTING -> {
                param1Label.setText("Numbers:");
                param1Field.setText("42, 7, 19, 3, 99, 15");
                param2Label.setVisible(false);
                param2Field.setVisible(false);
            }
            case MATRIX_MULTIPLICATION -> {
                param1Label.setText("Matrix A:");
                param1Field.setText("1,2,3;4,5,6");
                param2Label.setText("Matrix B:");
                param2Field.setText("7,8;9,10;11,12");
                param2Label.setVisible(true);
                param2Field.setVisible(true);
            }
            case WORD_COUNT -> {
                param1Label.setText("Text:");
                param1Field.setText("distributed systems and tcp sockets in java");
                param2Label.setVisible(false);
                param2Field.setVisible(false);
            }
        }
    }

    private void submitSelectedTask() {
        TaskType type = (TaskType) taskTypeCombo.getSelectedItem();
        if (type == null) return;

        Map<String, String> params = new LinkedHashMap<>();
        switch (type) {
            case PRIME_GENERATION -> {
                params.put("start", param1Field.getText().trim());
                params.put("end", param2Field.getText().trim());
            }
            case FACTORIAL -> params.put("n", param1Field.getText().trim());
            case ARRAY_SORTING -> params.put("numbers", param1Field.getText().trim());
            case MATRIX_MULTIPLICATION -> {
                params.put("matrixA", param1Field.getText().trim());
                params.put("matrixB", param2Field.getText().trim());
            }
            case WORD_COUNT -> params.put("text", param1Field.getText());
        }

        int priority = 0;
        try {
            priority = Integer.parseInt(priorityField.getText().trim());
        } catch (NumberFormatException ignored) {
        }

        final int prio = priority;
        new Thread(() -> {
            try {
                client.submitTask(type, params, prio);
            } catch (Exception ex) {
                SwingUtilities.invokeLater(() -> JOptionPane.showMessageDialog(
                        this, "Submission failed: " + ex.getMessage(), "Error", JOptionPane.ERROR_MESSAGE));
            }
        }).start();
    }

    private void refreshTaskTable() {
        taskModel.setRowCount(0);
        for (Task t : client.getLocalTasks()) {
            TaskResult r = client.getLocalResult(t.getTaskId());
            taskModel.addRow(new Object[]{
                    t.getTaskId(),
                    t.getTaskType().name(),
                    t.getStatus(),
                    t.getAssignedWorkerId() != null ? t.getAssignedWorkerId() : "-",
                    r != null ? (r.isSuccess() ? r.getOutput() : "FAILED: " + r.getErrorMessage()) : "-"
            });
        }
    }
}
