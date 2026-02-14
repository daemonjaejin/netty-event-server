package com.example.asyncnet.learning.ui;

import com.example.asyncnet.learning.client.ClientEventListener;
import com.example.asyncnet.learning.client.NettyLearningClient;
import com.example.asyncnet.learning.protocol.Message;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.WindowConstants;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.FlowLayout;
import java.awt.GridLayout;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.util.concurrent.CompletableFuture;

/**
 * Swing UI that controls Netty client connect/send/disconnect actions.
 * Netty 클라이언트의 connect/send/disconnect 동작을 제어하는 Swing UI이다.
 *
 * <p>Feature section: UI thread safety</p>
 * <p>기능 섹션: UI 스레드 안정성</p>
 * <p>- Swing event handlers run on EDT.</p>
 * <p>- Swing 이벤트 핸들러는 EDT에서 실행된다.</p>
 * <p>- Netty callbacks come from I/O threads.</p>
 * <p>- Netty 콜백은 I/O 스레드에서 들어온다.</p>
 * <p>- All UI updates are marshaled back to EDT via {@link SwingUtilities#invokeLater(Runnable)}.</p>
 * <p>- 모든 UI 갱신은 {@link SwingUtilities#invokeLater(Runnable)}로 EDT에 다시 위임된다.</p>
 */
public final class NettySwingClientApp extends JFrame {
    private final JTextField hostField = new JTextField("127.0.0.1");
    private final JTextField portField = new JTextField("19090");
    private final JCheckBox reconnectCheck = new JCheckBox("Auto Reconnect", true);
    private final JLabel statusValue = new JLabel("Disconnected");
    private final JTextField messageField = new JTextField();
    private final JTextArea logArea = new JTextArea();
    private final JButton connectButton = new JButton("Connect");
    private final JButton disconnectButton = new JButton("Disconnect");
    private final JButton sendButton = new JButton("Send");

    private NettyLearningClient client;

    /**
     * Constructs UI window and initializes controls.
     * UI 창을 생성하고 컨트롤을 초기화한다.
     */
    public NettySwingClientApp() {
        super("Netty 100% Learning Demo (Swing)");
        setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
        setSize(900, 540);
        setLocationRelativeTo(null);
        initUi();
        initActions();
        updateConnectedState(false);
    }

    /**
     * Launches Swing UI on EDT.
     * EDT에서 Swing UI를 시작한다.
     *
     * @param args ignored
     * @param args 사용하지 않음
     */
    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> {
            NettySwingClientApp app = new NettySwingClientApp();
            app.setVisible(true);
        });
    }

    /**
     * Builds UI components/layout.
     * UI 컴포넌트와 레이아웃을 구성한다.
     */
    private void initUi() {
        JPanel top = new JPanel(new GridLayout(2, 1, 0, 8));
        top.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));

        JPanel row1 = new JPanel(new GridLayout(1, 8, 8, 0));
        row1.add(new JLabel("Host"));
        row1.add(hostField);
        row1.add(new JLabel("Port"));
        row1.add(portField);
        row1.add(reconnectCheck);
        row1.add(connectButton);
        row1.add(disconnectButton);
        row1.add(new JLabel("Status:"));

        JPanel row2 = new JPanel(new BorderLayout(8, 0));
        JPanel statusPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 0, 0));
        statusPanel.add(statusValue);
        row2.add(statusPanel, BorderLayout.WEST);
        row2.add(messageField, BorderLayout.CENTER);
        row2.add(sendButton, BorderLayout.EAST);

        logArea.setEditable(false);
        logArea.setBackground(new Color(245, 245, 245));
        JScrollPane logScroll = new JScrollPane(logArea);
        logScroll.setBorder(BorderFactory.createTitledBorder("Event Log"));

        top.add(row1);
        top.add(row2);

        setLayout(new BorderLayout());
        add(top, BorderLayout.NORTH);
        add(logScroll, BorderLayout.CENTER);
    }

    /**
     * Registers UI actions for connect/disconnect/send/window close.
     * connect/disconnect/send/창 종료 UI 액션을 등록한다.
     */
    private void initActions() {
        connectButton.addActionListener(e -> onConnect());
        disconnectButton.addActionListener(e -> onDisconnect());
        sendButton.addActionListener(e -> onSend());
        messageField.addActionListener(e -> onSend());
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosed(WindowEvent e) {
                shutdownClient();
            }
        });
    }

    /**
     * Handles connect button action.
     * Connect 버튼 동작을 처리한다.
     */
    private void onConnect() {
        String host = hostField.getText().trim();
        int port;
        try {
            port = Integer.parseInt(portField.getText().trim());
        } catch (Exception e) {
            appendLog("Invalid port");
            return;
        }
        // Replace old client instance to avoid mixed callbacks from stale connection.
        // 오래된 연결의 콜백이 섞이지 않도록 기존 클라이언트 인스턴스를 교체한다.
        shutdownClient();
        client = new NettyLearningClient(new UiClientEventListener());
        appendLog("Connecting to " + host + ":" + port + " ...");
        CompletableFuture<Void> connectFuture = client.connect(host, port, reconnectCheck.isSelected());
        connectFuture.exceptionally(ex -> {
            appendLog("Initial connect failed: " + ex.getMessage());
            return null;
        });
    }

    /**
     * Handles disconnect button action.
     * Disconnect 버튼 동작을 처리한다.
     */
    private void onDisconnect() {
        if (client == null) {
            return;
        }
        appendLog("Disconnect requested");
        client.disconnect();
    }

    /**
     * Handles send button action.
     * Send 버튼 동작을 처리한다.
     */
    private void onSend() {
        if (client == null || !client.isConnected()) {
            appendLog("Connect first");
            return;
        }
        String text = messageField.getText().trim();
        if (text.isEmpty()) {
            return;
        }
        appendLog("SEND COMMAND: " + text);
        client.sendCommand(text);
        messageField.setText("");
    }

    /**
     * Updates component enabled-state and status color by connection state.
     * 연결 상태에 따라 컴포넌트 활성화 상태와 상태 색상을 갱신한다.
     *
     * @param connected current connection state
     * @param connected 현재 연결 상태
     */
    private void updateConnectedState(boolean connected) {
        connectButton.setEnabled(!connected);
        disconnectButton.setEnabled(connected);
        sendButton.setEnabled(connected);
        messageField.setEnabled(connected);
        hostField.setEnabled(!connected);
        portField.setEnabled(!connected);
        reconnectCheck.setEnabled(!connected);
        statusValue.setText(connected ? "Connected" : "Disconnected");
        statusValue.setForeground(connected ? new Color(0, 128, 0) : Color.RED);
    }

    /**
     * Appends one line to log area in a thread-safe way.
     * 스레드 안전하게 로그 영역에 한 줄을 추가한다.
     *
     * @param line log line
     * @param line 로그 한 줄
     */
    private void appendLog(String line) {
        Runnable run = () -> {
            logArea.append(line + System.lineSeparator());
            logArea.setCaretPosition(logArea.getDocument().getLength());
        };
        if (SwingUtilities.isEventDispatchThread()) {
            run.run();
        } else {
            SwingUtilities.invokeLater(run);
        }
    }

    /**
     * Closes current client instance quietly.
     * 현재 클라이언트 인스턴스를 조용히 종료한다.
     */
    private void shutdownClient() {
        if (client != null) {
            try {
                client.close();
            } catch (Exception ignored) {
                // no-op
                // 동작 없음
            }
            client = null;
        }
    }

    /**
     * Bridges Netty client callbacks to Swing UI actions.
     * Netty 클라이언트 콜백을 Swing UI 동작으로 연결한다.
     */
    private final class UiClientEventListener implements ClientEventListener {
        @Override
        /**
         * Applies state changes on EDT.
         * 상태 변경을 EDT에서 적용한다.
         *
         * @param connected true when client is connected
         * @param connected 클라이언트가 연결되었으면 true
         */
        public void onStateChanged(boolean connected) {
            SwingUtilities.invokeLater(() -> updateConnectedState(connected));
        }

        @Override
        /**
         * Appends log text to UI log area.
         * 로그 텍스트를 UI 로그 영역에 추가한다.
         *
         * @param logLine log text
         * @param logLine 로그 텍스트
         */
        public void onLog(String logLine) {
            appendLog(logLine);
        }

        @Override
        /**
         * Appends received message representation to UI log area.
         * 수신 메시지 표현을 UI 로그 영역에 추가한다.
         *
         * @param message inbound message
         * @param message 인바운드 메시지
         */
        public void onMessage(Message message) {
            appendLog("MESSAGE " + message);
        }
    }
}
