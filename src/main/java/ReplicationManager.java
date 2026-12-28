package main.java;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class ReplicationManager {

    private static final List<OutputStream> replicas =
            new CopyOnWriteArrayList<>();

    private static final ConcurrentHashMap<OutputStream, Long> acknowledgedOffsets =
            new ConcurrentHashMap<>();

    private static final Object REPLICATION_LOCK = new Object();
    private static final Object ACK_MONITOR = new Object();

    private static long replicationOffset = 0L;

    // Offset of the latest write command propagated by the master.
    private static long lastWriteOffset = 0L;

    private ReplicationManager() {
    }

    public static void addReplica(OutputStream output) {
        if (output != null && !replicas.contains(output)) {
            replicas.add(output);
            acknowledgedOffsets.put(output, 0L);

            synchronized (ACK_MONITOR) {
                ACK_MONITOR.notifyAll();
            }
        }
    }

    public static void removeReplica(OutputStream output) {
        if (output != null) {
            replicas.remove(output);
            acknowledgedOffsets.remove(output);

            synchronized (ACK_MONITOR) {
                ACK_MONITOR.notifyAll();
            }
        }
    }

    public static int count() {
        return replicas.size();
    }

    public static void acknowledge(OutputStream replica, long offset) {
        if (replica == null || !replicas.contains(replica) || offset < 0) {
            return;
        }

        acknowledgedOffsets.merge(replica, offset, Math::max);

        synchronized (ACK_MONITOR) {
            ACK_MONITOR.notifyAll();
        }
    }

    public static void propagate(String[] tokens) {
        if (tokens == null || tokens.length == 0) {
            return;
        }

        byte[] data = encodeCommand(tokens);

        synchronized (REPLICATION_LOCK) {
            replicationOffset += data.length;
            lastWriteOffset = replicationOffset;

            writeToReplicas(data);
        }
    }

    public static int waitForReplicas(int requiredReplicas, long timeoutMillis) {

        if (requiredReplicas < 0 || timeoutMillis < 0) {
            return count();
        }

        final long targetOffset;

        synchronized (REPLICATION_LOCK) {

            // No write commands have been propagated.
            // Return the number of connected replicas immediately.
            if (lastWriteOffset == 0L) {
                return count();
            }

            targetOffset = lastWriteOffset;

            byte[] getAck = encodeCommand(
                    new String[]{"REPLCONF", "GETACK", "*"}
            );

            writeToReplicas(getAck);

            // Include GETACK in the stream offset for subsequent commands.
            replicationOffset += getAck.length;
        }

        long deadlineNanos = timeoutMillis == 0
                ? Long.MAX_VALUE
                : System.nanoTime() + timeoutMillis * 1_000_000L;

        synchronized (ACK_MONITOR) {

            while (true) {

                int acknowledged = countAcknowledged(targetOffset);

                if (acknowledged >= requiredReplicas) {
                    return acknowledged;
                }

                if (timeoutMillis > 0) {

                    long remainingNanos =
                            deadlineNanos - System.nanoTime();

                    if (remainingNanos <= 0) {
                        return acknowledged;
                    }

                    long waitMillis = remainingNanos / 1_000_000L;

                    int waitNanos =
                            (int) (remainingNanos % 1_000_000L);

                    try {
                        ACK_MONITOR.wait(waitMillis, waitNanos);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return countAcknowledged(targetOffset);
                    }

                } else {

                    try {
                        ACK_MONITOR.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return countAcknowledged(targetOffset);
                    }
                }
            }
        }
    }

    private static int countAcknowledged(long targetOffset) {

        int count = 0;

        for (OutputStream replica : replicas) {

            Long acknowledged = acknowledgedOffsets.get(replica);

            if (acknowledged != null && acknowledged >= targetOffset) {
                count++;
            }
        }

        return count;
    }

    private static void writeToReplicas(byte[] data) {

        for (OutputStream replica : replicas) {

            try {
                synchronized (replica) {
                    replica.write(data);
                    replica.flush();
                }

            } catch (IOException e) {

                removeReplica(replica);

                try {
                    replica.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private static byte[] encodeCommand(String[] tokens) {

        StringBuilder request = new StringBuilder();

        request.append("*")
                .append(tokens.length)
                .append("\r\n");

        for (String token : tokens) {

            byte[] bytes = token.getBytes(StandardCharsets.UTF_8);

            request.append("$")
                    .append(bytes.length)
                    .append("\r\n")
                    .append(token)
                    .append("\r\n");
        }

        return request.toString().getBytes(StandardCharsets.UTF_8);
    }
}