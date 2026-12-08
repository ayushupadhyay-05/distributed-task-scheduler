package gui;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import java.awt.GridLayout;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Convenience Swing launcher to start a Server Dashboard, Worker GUIs, and Client GUIs.
 */
public class LauncherGUI extends JFrame {

    private final JTextField hostField = new JTextField("localhost");
    private final JTextField portField = new JTextField("9090");
    private final AtomicInteger workerSeq = new AtomicInteger(1);

    public LauncherGUI() {
        super("Distributed Task Scheduler - Launcher");
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setSize(420, 260);
        setLocationRelativeTo(null);

        JPanel panel = new JPanel(new GridLayout(5, 2, 8, 8));
        panel.setBorder(BorderFactory.createEmptyBorder(14, 14, 14, 14));

        panel.add(new JLabel("Server Host:"));
        panel.add(hostField);
        panel.add(new JLabel("Server Port:"));
        panel.add(portField);

        JButton startServerBtn = new JButton("Launch Server Dashboard");
        startServerBtn.addActionListener(e -> launchServer());
        panel.add(startServerBtn);

        JButton startWorkerBtn = new JButton("Launch Worker GUI");
        startWorkerBtn.addActionListener(e -> launchWorker());
        panel.add(startWorkerBtn);

        JButton startClientBtn = new JButton("Launch Client GUI");
        startClientBtn.addActionListener(e -> launchClient());
        panel.add(startClientBtn);

        JButton exitBtn = new JButton("Exit All");
        exitBtn.addActionListener(e -> System.exit(0));
        panel.add(exitBtn);

        add(panel);
    }

    private void launchServer() {
        try {
            int port = Integer.parseInt(portField.getText().trim());
            ServerDashboard dashboard = new ServerDashboard(port);
            portField.setText(String.valueOf(dashboard.getServerPort()));
            dashboard.setVisible(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Failed to start server: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void launchWorker() {
        try {
            String host = hostField.getText().trim();
            int port = Integer.parseInt(portField.getText().trim());
            String name = "worker-" + workerSeq.getAndIncrement();
            WorkerGUI gui = new WorkerGUI(host, port, name, 2);
            gui.setVisible(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Failed to connect worker: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void launchClient() {
        try {
            String host = hostField.getText().trim();
            int port = Integer.parseInt(portField.getText().trim());
            ClientGUI gui = new ClientGUI(host, port);
            gui.setVisible(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Failed to connect client: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new LauncherGUI().setVisible(true));
    }
}
