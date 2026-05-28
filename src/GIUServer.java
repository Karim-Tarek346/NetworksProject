/*
 * GIU-Net UDP Chat - Server (CNET101, Spring 2026)
 *
 * Team:
 *   Karim   19008373  (last digit 3)
 *   Kouta   19009662  (last digit 2)
 *   Seif    19003373  (last digit 3)   <-- lowest ID, Team Leader
 *
 * Handshake string: HELLO-GIU-19003373-8 / OK-GIU-19003373-8
 *   Sum of last digits = 3 + 2 + 3 = 8
 *
 * Port derivation (spec section 4.6):
 *   Last 4 digits of 19003373 = 3373.  3373 >= 1024, so no +1000 offset.
 *   PORT = 3373.
 */
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class GIUServer {
    private static final int    PORT       = 3373;
    private static final String LEADER_ID  = "19003373";
    private static final int    DIGIT_SUM  = 8;
    private static final String HELLO      = "HELLO-GIU-" + LEADER_ID + "-" + DIGIT_SUM;
    private static final String OK         = "OK-GIU-"    + LEADER_ID + "-" + DIGIT_SUM;
    private static final int    TIMEOUT_MS = 3000;
    private static final int    MAX_BUF    = 1024;

    // GIU-Net packet = 2-byte big-endian sequence number + UTF-8 payload (spec section 4.2).
    static byte[] buildPacket(int seqNum, String payload) {
        byte[] payloadBytes = payload.getBytes(StandardCharsets.UTF_8);
        byte[] packet = new byte[2 + payloadBytes.length];
        packet[0] = (byte) ((seqNum >> 8) & 0xFF);
        packet[1] = (byte) (seqNum        & 0xFF);
        System.arraycopy(payloadBytes, 0, packet, 2, payloadBytes.length);
        return packet;
    }

    // Reads the 2-byte big-endian seq num. toUnsignedInt is required because Java's byte is signed.
    static int readSeqNum(byte[] packet) {
        return (Byte.toUnsignedInt(packet[0]) << 8) | Byte.toUnsignedInt(packet[1]);
    }

    static String readPayload(byte[] data, int length) {
        if (length <= 2) return "";
        return new String(data, 2, length - 2, StandardCharsets.UTF_8);
    }

    // LinkedBlockingQueue (not SynchronousQueue): the sender enters poll() AFTER socket.send(),
    // so an ACK that arrives in between would be silently dropped by a SynchronousQueue.
    static final BlockingQueue<Integer> ackQueue     = new LinkedBlockingQueue<>();
    static final AtomicBoolean          shuttingDown = new AtomicBoolean(false);
    static InetAddress    clientAddress;
    static int            clientPort;
    static DatagramSocket socket;

    static boolean performHandshake() throws Exception {
        byte[] buf = new byte[MAX_BUF];
        DatagramPacket incoming = new DatagramPacket(buf, buf.length);
        System.out.println("[SERVER] Waiting for HELLO on port " + PORT + "...");
        socket.receive(incoming);
        clientAddress = incoming.getAddress();
        clientPort    = incoming.getPort();

        byte[] raw = new byte[incoming.getLength()];
        System.arraycopy(incoming.getData(), 0, raw, 0, incoming.getLength());
        GIULogger.log("RECV", raw, System.currentTimeMillis());

        String payload = readPayload(raw, raw.length);
        System.out.println("[SERVER] Received: " + payload);

        if (!payload.equals(HELLO)) {
            // Any mismatch (wrong leader ID, wrong sum, wrong format) -> REJECTED + abort (spec section 4.4).
            byte[] rejected = buildPacket(0, "REJECTED");
            socket.send(new DatagramPacket(rejected, rejected.length, clientAddress, clientPort));
            GIULogger.log("SEND", rejected, System.currentTimeMillis());
            System.out.println("[SERVER] Handshake rejected. Closing.");
            return false;
        }

        byte[] ok = buildPacket(0, OK);
        socket.send(new DatagramPacket(ok, ok.length, clientAddress, clientPort));
        GIULogger.log("SEND", ok, System.currentTimeMillis());
        System.out.println("[SERVER] Handshake accepted. Connection established.");
        return true;
    }

    // Receiver thread: drains the socket so the sender thread can read stdin without blocking.
    // Dispatch is by payload content (ACK / EXIT / chat DATA) per spec section 4.3.
    static void startReceiverThread() {
        Thread receiver = new Thread(() -> {
            byte[] buf = new byte[MAX_BUF];

            while (!shuttingDown.get()) {
                try {
                    DatagramPacket incoming = new DatagramPacket(buf, buf.length);
                    socket.receive(incoming);

                    byte[] raw = new byte[incoming.getLength()];
                    System.arraycopy(incoming.getData(), 0, raw, 0, incoming.getLength());
                    GIULogger.log("RECV", raw, System.currentTimeMillis());

                    int    seq     = readSeqNum(raw);
                    String payload = readPayload(raw, raw.length);

                    if (payload.equals("EXIT")) {
                        System.out.println("[Connection closed by remote.]");
                        shuttingDown.set(true);
                        socket.close();
                        // Sender thread is blocked inside Scanner.hasNextLine() and can't be
                        // interrupted; force JVM exit so we terminate as spec section 4.5.3 requires.
                        System.exit(0);
                        return;

                    } else if (payload.startsWith("ACK:")) {
                        int ackedSeq = Integer.parseInt(payload.substring(4));
                        ackQueue.offer(ackedSeq); // hand off to sender thread waiting in poll(...)

                    } else {
                        // Chat DATA packet -- print and ACK back with the SAME sequence number.
                        System.out.println("[RECEIVED] " + payload);
                        String ackStr = "ACK:" + seq;
                        byte[] ackPkt = buildPacket(0, ackStr);
                        socket.send(new DatagramPacket(ackPkt, ackPkt.length, clientAddress, clientPort));
                        GIULogger.log("SEND", ackPkt, System.currentTimeMillis());
                    }
                } catch (Exception e) {
                    if (!shuttingDown.get()) {
                        System.err.println("[RECEIVER ERROR] " + e.getMessage());
                    }
                    return;
                }
            }
        });
        receiver.setDaemon(true);
        receiver.start();
    }

    // Sender thread: reads stdin lines, sends each as a DATA packet, waits up to TIMEOUT_MS for ACK.
    // Up to 2 attempts total (initial send + 1 retransmit) per spec section 4.5.2 before declaring loss.
    static void startSenderThread() {
        Thread sender = new Thread(() -> {
            Scanner keyboard = new Scanner(System.in);
            int seqNum = 1; // DATA packets start at seq 1; seq 0 is reserved for handshake/control.

            while (!shuttingDown.get()) {
                System.out.print("[YOU]: ");
                if (!keyboard.hasNextLine()) break;
                String line = keyboard.nextLine().trim();

                if (line.isEmpty()) continue;

                if (line.equals("EXIT")) {
                    try {
                        byte[] exitPkt = buildPacket(0, "EXIT");
                        socket.send(new DatagramPacket(exitPkt, exitPkt.length, clientAddress, clientPort));
                        GIULogger.log("SEND", exitPkt, System.currentTimeMillis());
                    } catch (Exception e) { /* socket may already be closed; nothing to do */ }
                    System.out.println("[SERVER] Disconnected.");
                    shuttingDown.set(true);
                    socket.close();
                    return;
                }

                byte[] dataPkt = buildPacket(seqNum, line);
                boolean acked  = false;

                for (int attempt = 1; attempt <= 2; attempt++) {
                    try {
                        socket.send(new DatagramPacket(dataPkt, dataPkt.length, clientAddress, clientPort));
                        GIULogger.log("SEND", dataPkt, System.currentTimeMillis());

                        Integer ack      = null;
                        long    deadline = System.currentTimeMillis() + TIMEOUT_MS;

                        while (System.currentTimeMillis() < deadline) {
                            long remaining = deadline - System.currentTimeMillis();
                            if (remaining <= 0) break;
                            ack = ackQueue.poll(remaining, TimeUnit.MILLISECONDS);
                            // Filter: only the ACK matching the current seqNum counts. Stale ACKs are discarded.
                            if (ack != null && ack == seqNum) {
                                acked = true;
                                break;
                            }
                        }

                        if (acked) break;
                        if (attempt == 1) {
                            System.out.println("[TIMEOUT] Retrying...");
                        }
                    } catch (Exception e) {
                        if (!shuttingDown.get())
                            System.err.println("[SENDER ERROR] " + e.getMessage());
                        return;
                    }
                }

                if (!acked) {
                    System.out.println("[CONNECTION LOST]");
                    shuttingDown.set(true);
                    socket.close();
                    return;
                }

                seqNum++;
            }
        });

        sender.start();
        try { sender.join(); } catch (InterruptedException e) { /* ignore */ }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("[SERVER] Starting on port " + PORT);
        socket = new DatagramSocket(PORT);

        boolean connected = performHandshake();
        if (!connected) {
            socket.close();
            return;
        }

        startReceiverThread();
        startSenderThread();

        System.out.println("[SERVER] Session ended.");
        if (!socket.isClosed()) socket.close();
    }
}
