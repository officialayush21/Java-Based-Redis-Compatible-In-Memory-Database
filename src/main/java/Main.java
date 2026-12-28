package main.java;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

class ConnectThread extends Thread {

    // Shared registry: channel -> clients currently subscribed to that channel.
    private static final Map<String, Set<ConnectThread>> channelSubscribers =
            new ConcurrentHashMap<>();

    public static int getSubscriberCount(String channel) {
        Set<ConnectThread> subscribers = channelSubscribers.get(channel);
        return subscribers == null ? 0 : subscribers.size();
    }

    /*
     * Deliver a published message to every client currently subscribed
     * to the channel. The returned count is the number of registered
     * subscribers.
     */
    public static int publishMessage(String channel, String message) {
        Set<ConnectThread> subscribers = channelSubscribers.get(channel);

        if (subscribers == null || subscribers.isEmpty()) {
            return 0;
        }

        ConnectThread[] recipients =
                subscribers.toArray(new ConnectThread[0]);

        String response = "*3\r\n"
                + bulkString("message")
                + bulkString(channel)
                + bulkString(message);

        for (ConnectThread subscriber : recipients) {
            subscriber.deliverMessage(response);
        }

        return recipients.length;
    }

    private static String bulkString(String value) {
        int byteLength = value.getBytes(StandardCharsets.UTF_8).length;
        return "$" + byteLength + "\r\n" + value + "\r\n";
    }

    private void deliverMessage(String response) {
        OutputStream output = clientOutput;

        if (output == null) {
            return;
        }

        try {
            synchronized (output) {
                output.write(response.getBytes(StandardCharsets.UTF_8));
                output.flush();
            }
        } catch (IOException e) {
            try {
                clientSocket.close();
            } catch (IOException ignored) {
            }
        }
    }

    private final Socket clientSocket;
    private volatile OutputStream clientOutput;
    private OutputStream replicaOutput;

    // Each client maintains its own subscribed channels.
    private final Set<String> subscribedChannels = new HashSet<>();

    private boolean subscribedMode = false;

    private static final byte[] EMPTY_RDB = Base64.getDecoder().decode(
            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
    );

    public ConnectThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
    }

    private String handleSubscribe(String[] parts) {

        if (parts.length < 2) {
            return "-ERR wrong number of arguments for SUBSCRIBE\r\n";
        }

        StringBuilder response = new StringBuilder();

        for (int i = 1; i < parts.length; i++) {
            String channel = parts[i];

            // Register this client only once per channel.
            if (subscribedChannels.add(channel)) {
                channelSubscribers
                        .computeIfAbsent(
                                channel,
                                key -> ConcurrentHashMap.newKeySet()
                        )
                        .add(this);
            }

            response.append("*3\r\n")
                    .append(bulkString("subscribe"))
                    .append(bulkString(channel))
                    .append(":")
                    .append(subscribedChannels.size())
                    .append("\r\n");
        }

        subscribedMode = true;

        return response.toString();
    }

    /*
     * Unsubscribe from one or more channels.
     *
     * With no channel arguments, unsubscribe from all channels.
     * If there are no subscriptions, return:
     * ["unsubscribe", null, 0]
     */
    private String handleUnsubscribe(String[] parts) {

        StringBuilder response = new StringBuilder();

        // UNSUBSCRIBE without arguments means unsubscribe from all channels.
        if (parts.length == 1) {

            if (subscribedChannels.isEmpty()) {
                response.append("*3\r\n")
                        .append(bulkString("unsubscribe"))
                        .append("$-1\r\n")
                        .append(":0\r\n");

                return response.toString();
            }

            // Copy before modifying the subscribed-channel set.
            List<String> channels =
                    new ArrayList<>(subscribedChannels);

            for (String channel : channels) {

                removeSubscription(channel);

                response.append("*3\r\n")
                        .append(bulkString("unsubscribe"))
                        .append(bulkString(channel))
                        .append(":")
                        .append(subscribedChannels.size())
                        .append("\r\n");
            }

            return response.toString();
        }

        // UNSUBSCRIBE with explicitly supplied channel names.
        for (int i = 1; i < parts.length; i++) {

            String channel = parts[i];

            removeSubscription(channel);

            response.append("*3\r\n")
                    .append(bulkString("unsubscribe"))
                    .append(bulkString(channel))
                    .append(":")
                    .append(subscribedChannels.size())
                    .append("\r\n");
        }

        return response.toString();
    }

    /*
     * Remove this client from its local subscription set and shared registry.
     * If the channel does not exist in this client's set, do nothing.
     */
    private void removeSubscription(String channel) {

        if (!subscribedChannels.remove(channel)) {
            return;
        }

        channelSubscribers.computeIfPresent(
                channel,
                (key, subscribers) -> {

                    subscribers.remove(this);

                    return subscribers.isEmpty()
                            ? null
                            : subscribers;
                }
        );
    }

    private boolean isAllowedInSubscribedMode(String command) {

        return switch (command.toUpperCase()) {
            case "SUBSCRIBE",
                 "UNSUBSCRIBE",
                 "PSUBSCRIBE",
                 "PUNSUBSCRIBE",
                 "PING",
                 "QUIT",
                 "RESET" -> true;

            default -> false;
        };
    }

    private String subscribedModeError(String command) {

        return "-ERR Can't execute '" + command.toLowerCase()
                + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE "
                + "/ PING / QUIT / RESET are allowed in this context\r\n";
    }

    @Override
    public void run() {

        try (
                InputStream input = clientSocket.getInputStream();
                OutputStream output = clientSocket.getOutputStream()
        ) {

            RespParser parser = new RespParser(input);
            clientOutput = output;
            replicaOutput = output;

            String[] parts;

            while ((parts = parser.readCommand()) != null) {

                if (parts.length == 0) {
                    continue;
                }

                String command = parts[0].toUpperCase();

                // Reject commands that are not allowed in subscribed mode.
                if (subscribedMode
                        && !isAllowedInSubscribedMode(command)) {

                    String response = subscribedModeError(command);

                    synchronized (output) {
                        output.write(
                                response.getBytes(StandardCharsets.UTF_8)
                        );
                        output.flush();
                    }

                    continue;
                }

                // SUBSCRIBE is handled per client.
                if (command.equals("SUBSCRIBE")) {

                    String response = handleSubscribe(parts);

                    synchronized (output) {
                        output.write(
                                response.getBytes(StandardCharsets.UTF_8)
                        );
                        output.flush();
                    }

                    continue;
                }

                // UNSUBSCRIBE is handled per client.
                if (command.equals("UNSUBSCRIBE")) {

                    String response = handleUnsubscribe(parts);

                    synchronized (output) {
                        output.write(
                                response.getBytes(StandardCharsets.UTF_8)
                        );
                        output.flush();
                    }

                    continue;
                }

                // PING has a different response in subscribed mode.
                if (command.equals("PING") && subscribedMode) {

                    String response = "*2\r\n"
                            + "$4\r\n"
                            + "pong\r\n"
                            + "$0\r\n"
                            + "\r\n";

                    synchronized (output) {
                        output.write(
                                response.getBytes(StandardCharsets.UTF_8)
                        );
                        output.flush();
                    }

                    continue;
                }

                if (parts.length == 3
                        && command.equals("REPLCONF")
                        && parts[1].equalsIgnoreCase("ACK")) {

                    try {
                        long acknowledgedOffset = Long.parseLong(parts[2]);

                        ReplicationManager.acknowledge(
                                output,
                                acknowledgedOffset
                        );

                    } catch (NumberFormatException ignored) {
                    }

                    continue;
                }

                String response = CommandHandler.handle(parts);

                synchronized (output) {
                    output.write(
                            response.getBytes(StandardCharsets.UTF_8)
                    );
                    output.flush();
                }

                if (command.equals("QUIT")) {
                    break;
                }

                if (command.equals("PSYNC")
                        && response.startsWith("+FULLRESYNC")) {

                    String rdbHeader = "$" + EMPTY_RDB.length + "\r\n";

                    synchronized (output) {
                        output.write(
                                rdbHeader.getBytes(StandardCharsets.UTF_8)
                        );
                        output.write(EMPTY_RDB);
                        output.flush();
                    }

                    ReplicationManager.addReplica(output);
                }
            }

        } catch (IOException e) {

            System.out.println(
                    "Client disconnected: " + e.getMessage()
            );

        } finally {

            clientOutput = null;

            // Remove this client from every channel when it disconnects.
            for (String channel :
                    new ArrayList<>(subscribedChannels)) {

                removeSubscription(channel);
            }

            if (replicaOutput != null) {
                ReplicationManager.removeReplica(replicaOutput);
            }

            try {
                clientSocket.close();

            } catch (IOException e) {

                System.out.println(
                        "Error closing client socket: " + e.getMessage()
                );
            }
        }
    }
}


class RespParser {

    private final InputStream input;

    RespParser(InputStream input) {
        this.input = input;
    }

    String[] readCommand() throws IOException {

        String firstLine = readLine();

        if (firstLine == null) {
            return null;
        }

        if (!firstLine.startsWith("*")) {
            throw new IOException(
                    "Expected RESP array, received: " + firstLine
            );
        }

        int argumentCount;

        try {
            argumentCount = Integer.parseInt(firstLine.substring(1));

        } catch (NumberFormatException e) {

            throw new IOException(
                    "Invalid RESP array length: " + firstLine,
                    e
            );
        }

        if (argumentCount < 0) {
            throw new IOException("Invalid negative RESP array length");
        }

        String[] parts = new String[argumentCount];

        for (int i = 0; i < argumentCount; i++) {

            String header = readLine();

            if (header == null || !header.startsWith("$")) {
                throw new IOException(
                        "Expected RESP bulk string header"
                );
            }

            int length;

            try {
                length = Integer.parseInt(header.substring(1));

            } catch (NumberFormatException e) {

                throw new IOException(
                        "Invalid RESP bulk string length: " + header,
                        e
                );
            }

            if (length < 0) {
                throw new IOException(
                        "Null bulk strings are not valid command arguments"
                );
            }

            byte[] data = input.readNBytes(length);

            if (data.length != length) {
                return null;
            }

            int carriageReturn = input.read();
            int lineFeed = input.read();

            if (carriageReturn != '\r' || lineFeed != '\n') {
                throw new IOException(
                        "Invalid RESP bulk string terminator"
                );
            }

            parts[i] = new String(data, StandardCharsets.UTF_8);
        }

        return parts;
    }

    private String readLine() throws IOException {

        StringBuilder result = new StringBuilder();

        int b;

        while ((b = input.read()) != -1) {

            if (b == '\n') {
                return result.toString();
            }

            if (b != '\r') {
                result.append((char) b);
            }
        }

        return result.length() == 0 ? null : result.toString();
    }
}


class ReplicationThread extends Thread {

    private final String masterHost;
    private final int masterPort;
    private final int listeningPort;

    ReplicationThread(
            String masterHost,
            int masterPort,
            int listeningPort
    ) {

        super("redis-replication-thread");

        this.masterHost = masterHost;
        this.masterPort = masterPort;
        this.listeningPort = listeningPort;

        setDaemon(true);
    }

    private static String readMasterLine(InputStream input)
            throws IOException {

        StringBuilder line = new StringBuilder();

        int b;

        while ((b = input.read()) != -1) {

            if (b == '\n') {
                return line.toString();
            }

            if (b != '\r') {
                line.append((char) b);
            }
        }

        throw new IOException(
                "Master closed the connection during handshake"
        );
    }

    private static void writeCommand(
            OutputStream output,
            String... command
    ) throws IOException {

        StringBuilder request = new StringBuilder();

        request.append('*')
                .append(command.length)
                .append("\r\n");

        for (String argument : command) {

            byte[] bytes = argument.getBytes(StandardCharsets.UTF_8);

            request.append('$')
                    .append(bytes.length)
                    .append("\r\n")
                    .append(argument)
                    .append("\r\n");
        }

        output.write(
                request.toString().getBytes(StandardCharsets.UTF_8)
        );

        output.flush();
    }

    private static void expectResponse(
            InputStream input,
            String expected
    ) throws IOException {

        String response = readMasterLine(input);

        if (!response.equals(expected)) {
            throw new IOException(
                    "Expected " + expected
                            + " from master, received: " + response
            );
        }
    }

    private static void readInitialRdb(InputStream input)
            throws IOException {

        String fullResync = readMasterLine(input);

        if (!fullResync.startsWith("+FULLRESYNC ")) {
            throw new IOException(
                    "Expected FULLRESYNC response, received: " + fullResync
            );
        }

        String rdbHeader = readMasterLine(input);

        if (rdbHeader.length() < 2 || rdbHeader.charAt(0) != '$') {
            throw new IOException(
                    "Expected RDB bulk length, received: " + rdbHeader
            );
        }

        int rdbLength;

        try {
            rdbLength = Integer.parseInt(rdbHeader.substring(1));

        } catch (NumberFormatException e) {

            throw new IOException(
                    "Invalid RDB bulk length: " + rdbHeader,
                    e
            );
        }

        if (rdbLength < 0) {
            throw new IOException("Invalid negative RDB bulk length");
        }

        byte[] rdb = input.readNBytes(rdbLength);

        if (rdb.length != rdbLength) {
            throw new IOException(
                    "Master closed connection during RDB transfer"
            );
        }
    }

    private static long respArrayByteLength(String[] command) {

        long length = ("*" + command.length + "\r\n")
                .getBytes(StandardCharsets.UTF_8).length;

        for (String argument : command) {

            int argumentLength =
                    argument.getBytes(StandardCharsets.UTF_8).length;

            length += ("$" + argumentLength + "\r\n")
                    .getBytes(StandardCharsets.UTF_8).length;

            length += argumentLength;
            length += 2;
        }

        return length;
    }

    @Override
    public void run() {

        try (Socket masterSocket = new Socket()) {

            masterSocket.connect(
                    new InetSocketAddress(masterHost, masterPort),
                    5000
            );

            masterSocket.setSoTimeout(0);

            InputStream input = masterSocket.getInputStream();
            OutputStream output = masterSocket.getOutputStream();

            writeCommand(output, "PING");
            expectResponse(input, "+PONG");

            writeCommand(
                    output,
                    "REPLCONF",
                    "listening-port",
                    String.valueOf(listeningPort)
            );

            expectResponse(input, "+OK");

            writeCommand(
                    output,
                    "REPLCONF",
                    "capa",
                    "psync2"
            );

            expectResponse(input, "+OK");

            writeCommand(output, "PSYNC", "?", "-1");

            readInitialRdb(input);

            System.out.println(
                    "Replication established with master at "
                            + masterHost + ":" + masterPort
            );

            RespParser parser = new RespParser(input);

            String[] command;
            long replicationOffset = 0L;

            while ((command = parser.readCommand()) != null) {

                if (command.length == 0) {
                    continue;
                }

                long commandBytes = respArrayByteLength(command);

                if (command.length == 3
                        && command[0].equalsIgnoreCase("REPLCONF")
                        && command[1].equalsIgnoreCase("GETACK")) {

                    writeCommand(
                            output,
                            "REPLCONF",
                            "ACK",
                            String.valueOf(replicationOffset)
                    );

                } else {

                    CommandHandler.handle(command);
                }

                replicationOffset += commandBytes;
            }

        } catch (IOException e) {

            System.err.println(
                    "Replication connection failed: " + e.getMessage()
            );
        }
    }
}


public class Main {

    public static volatile String role = "master";

    public static volatile String dir = System.getProperty("user.dir");
    public static volatile String dbfilename = "dump.rdb";

    public static volatile String appendonly = "no";
    public static volatile String appenddirname = "appendonlydir";
    public static volatile String appendfilename = "appendonly.aof";
    public static volatile String appendfsync = "everysec";

    public static volatile boolean replayingAof = false;

    private static final Object AOF_LOCK = new Object();

    /*
     * Returns the last incremental AOF filename listed in the manifest.
     */
    private static String getActiveAofFileName(Path manifestFile)
            throws IOException {

        if (Files.notExists(manifestFile)) {
            throw new IOException(
                    "AOF manifest does not exist: " + manifestFile
            );
        }

        String manifest = Files.readString(
                manifestFile,
                StandardCharsets.UTF_8
        );

        String activeFileName = null;

        for (String line : manifest.split("\\R")) {

            String trimmed = line.trim();

            if (!trimmed.startsWith("file ")) {
                continue;
            }

            String[] fields = trimmed.split("\\s+");

            if (fields.length >= 6
                    && fields[0].equals("file")
                    && fields[4].equals("type")
                    && fields[5].equals("i")) {

                activeFileName = fields[1];
            }
        }

        if (activeFileName == null) {
            throw new IOException(
                    "No active incremental AOF file found in manifest"
            );
        }

        return activeFileName;
    }

    /*
     * Resolves the AOF file while preventing paths outside the
     * configured append-only directory.
     */
    private static Path resolveAofFile(
            Path appendOnlyDirectory,
            String activeFileName
    ) throws IOException {

        Path normalizedDirectory = appendOnlyDirectory.toAbsolutePath()
                .normalize();

        Path aofFile = normalizedDirectory.resolve(activeFileName)
                .normalize();

        if (!aofFile.startsWith(normalizedDirectory)) {
            throw new IOException("Invalid AOF filename in manifest");
        }

        return aofFile;
    }

    public static void appendToAof(String[] tokens) throws IOException {

        if (!"yes".equalsIgnoreCase(appendonly)) {
            return;
        }

        synchronized (AOF_LOCK) {

            Path appendOnlyDirectory = Path.of(dir, appenddirname);

            Path manifestFile = appendOnlyDirectory.resolve(
                    appendfilename + ".manifest"
            );

            String activeFileName = getActiveAofFileName(manifestFile);

            Path aofFile = resolveAofFile(
                    appendOnlyDirectory,
                    activeFileName
            );

            StringBuilder resp = new StringBuilder();

            resp.append('*')
                    .append(tokens.length)
                    .append("\r\n");

            for (String token : tokens) {

                int byteLength =
                        token.getBytes(StandardCharsets.UTF_8).length;

                resp.append('$')
                        .append(byteLength)
                        .append("\r\n")
                        .append(token)
                        .append("\r\n");
            }

            byte[] commandBytes =
                    resp.toString().getBytes(StandardCharsets.UTF_8);

            try (FileChannel channel = FileChannel.open(
                    aofFile,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND
            )) {

                ByteBuffer buffer = ByteBuffer.wrap(commandBytes);

                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }

                if ("always".equalsIgnoreCase(appendfsync)) {
                    channel.force(true);
                }
            }
        }
    }

    private static void initializeAof() throws IOException {

        Path appendOnlyDirectory = Path.of(dir, appenddirname);

        Files.createDirectories(appendOnlyDirectory);

        Path manifestFile = appendOnlyDirectory.resolve(
                appendfilename + ".manifest"
        );

        if (Files.exists(manifestFile)) {
            return;
        }

        String initialAofName = appendfilename + ".1.incr.aof";

        Path initialAofFile =
                appendOnlyDirectory.resolve(initialAofName);

        if (Files.notExists(initialAofFile)) {
            Files.createFile(initialAofFile);
        }

        String manifestContent =
                "file " + initialAofName + " seq 1 type i\n";

        Files.writeString(
                manifestFile,
                manifestContent,
                StandardCharsets.UTF_8
        );
    }

    /*
     * Replay every RESP-encoded command from the active incremental AOF.
     */
    private static void replayAof() throws IOException {

        if (!"yes".equalsIgnoreCase(appendonly)) {
            return;
        }

        Path appendOnlyDirectory = Path.of(dir, appenddirname);

        Path manifestFile = appendOnlyDirectory.resolve(
                appendfilename + ".manifest"
        );

        if (Files.notExists(manifestFile)) {
            return;
        }

        String activeFileName = getActiveAofFileName(manifestFile);

        Path aofFile = resolveAofFile(
                appendOnlyDirectory,
                activeFileName
        );

        if (Files.notExists(aofFile)) {
            throw new IOException(
                    "AOF file does not exist: " + aofFile
            );
        }

        int replayedCommands = 0;

        replayingAof = true;

        try (InputStream input = Files.newInputStream(aofFile)) {

            RespParser parser = new RespParser(input);

            String[] command;

            while ((command = parser.readCommand()) != null) {

                if (command.length == 0) {
                    continue;
                }

                CommandHandler.handle(command);

                replayedCommands++;
            }

        } finally {
            replayingAof = false;
        }

        System.out.println(
                "AOF replay completed: "
                        + replayedCommands
                        + " commands from "
                        + aofFile
        );
    }

    public static void main(String[] args) {

        int port = 6379;

        boolean isReplica = false;

        String masterHost = null;
        int masterPort = -1;

        for (int i = 0; i < args.length; i++) {

            if (args[i].equals("--port")) {

                if (i + 1 < args.length) {
                    try {
                        port = Integer.parseInt(args[++i]);

                    } catch (NumberFormatException e) {

                        System.err.println("Invalid port. Using 6379.");
                        port = 6379;
                    }
                }

            } else if (args[i].equals("--dir")) {

                if (i + 1 < args.length) {
                    dir = args[++i];
                }

            } else if (args[i].equals("--dbfilename")) {

                if (i + 1 < args.length) {
                    dbfilename = args[++i];
                }

            } else if (args[i].equals("--appendonly")) {

                if (i + 1 < args.length) {
                    appendonly = args[++i];
                }

            } else if (args[i].equals("--appenddirname")) {

                if (i + 1 < args.length) {
                    appenddirname = args[++i];
                }

            } else if (args[i].equals("--appendfilename")) {

                if (i + 1 < args.length) {
                    appendfilename = args[++i];
                }

            } else if (args[i].equals("--appendfsync")) {

                if (i + 1 < args.length) {
                    appendfsync = args[++i];
                }

            } else if (args[i].equals("--replicaof")) {

                if (i + 1 < args.length) {

                    isReplica = true;

                    String[] masterDetails =
                            args[++i].trim().split("\\s+");

                    if (masterDetails.length != 2) {
                        System.err.println(
                                "Invalid --replicaof argument. "
                                        + "Expected: <host> <port>"
                        );
                        return;
                    }

                    masterHost = masterDetails[0];

                    try {
                        masterPort = Integer.parseInt(masterDetails[1]);

                    } catch (NumberFormatException e) {

                        System.err.println("Invalid master port.");
                        return;
                    }
                }
            }
        }

        role = isReplica ? "slave" : "master";

        if (!isReplica) {
            RedisRdbLoader.load(dir, dbfilename);
        }

        if ("yes".equalsIgnoreCase(appendonly)) {

            try {
                initializeAof();
                replayAof();

            } catch (IOException e) {

                System.err.println(
                        "Failed to initialize or replay AOF: "
                                + e.getMessage()
                );

                return;
            }
        }

        try (ServerSocket serverSocket = new ServerSocket()) {

            serverSocket.setReuseAddress(true);

            serverSocket.bind(new InetSocketAddress(port));

            System.out.println(
                    "Server is listening on port "
                            + port
                            + " with role "
                            + role
            );

            if (isReplica) {

                new ReplicationThread(
                        masterHost,
                        masterPort,
                        port
                ).start();
            }

            while (true) {

                Socket clientSocket = serverSocket.accept();

                new ConnectThread(clientSocket).start();
            }

        } catch (IOException e) {

            System.err.println(
                    "Server exception: " + e.getMessage()
            );

            e.printStackTrace();
        }
    }
}
