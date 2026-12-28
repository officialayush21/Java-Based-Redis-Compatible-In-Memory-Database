package main.java;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;

public class CommandHandler {

    private static final Map<String, String> cache = new ConcurrentHashMap<>();
    private static final Map<String, Long> cacheExpiry = new ConcurrentHashMap<>();

    private static final Map<String, LinkedBlockingDeque<String>> cacheList =
            new ConcurrentHashMap<>();

    private static final Map<String, List<Map<String, String>>> streams =
            new ConcurrentHashMap<>();

    // Sorted sets: key -> (member -> score)
    private static final Map<String, Map<String, Double>> sortedSets =
            new ConcurrentHashMap<>();

    // ACL state for the default user.
    private static volatile boolean defaultUserNoPass = true;
    private static final java.util.Set<String> defaultUserPasswordHashes =
            ConcurrentHashMap.newKeySet();

    private static final Object STREAMS_MONITOR = new Object();

    private static final Map<String, Long> keyVersions =
            new ConcurrentHashMap<>();

    // Authentication is per connection (CommandHandler.handle runs on the
    // connection's thread). A connection is initially authenticated only when
    // the default user still has the nopass flag.
    private static final ThreadLocal<Boolean> authenticated =
            ThreadLocal.withInitial(() -> defaultUserNoPass);

    private static final ThreadLocal<Boolean> inTransaction =
            ThreadLocal.withInitial(() -> false);

    private static final ThreadLocal<List<String[]>> transactionQueue =
            ThreadLocal.withInitial(ArrayList::new);

    private static final ThreadLocal<Map<String, Long>> watchedKeyVersions =
            ThreadLocal.withInitial(ConcurrentHashMap::new);

    // Geospatial encoding constants.
    private static final int GEO_STEP = 26;

    private static final double GEO_MIN_LON = -180.0;
    private static final double GEO_MAX_LON = 180.0;
    private static final double GEO_MIN_LAT = -85.05112878;
    private static final double GEO_MAX_LAT = 85.05112878;

    // Redis's Earth radius, in meters.
    private static final double EARTH_RADIUS_METERS = 6372797.560856;

    private static void markKeyModified(String key) {
        keyVersions.merge(key, 1L, Long::sum);
    }

    private static boolean hasWatchedKeyChanged() {
        Map<String, Long> watched = watchedKeyVersions.get();

        for (Map.Entry<String, Long> entry : watched.entrySet()) {
            String key = entry.getKey();
            long watchedVersion = entry.getValue();
            long currentVersion = keyVersions.getOrDefault(key, 0L);

            if (watchedVersion != currentVersion) {
                return true;
            }
        }

        return false;
    }

    private static void clearWatchState() {
        watchedKeyVersions.remove();
    }

    // Loads a key-value pair from an RDB file.
    public static void loadRdbEntry(
            String key,
            String value,
            Long expiryTime
    ) {
        cache.put(key, value);
        cacheList.remove(key);
        streams.remove(key);
        sortedSets.remove(key);

        if (expiryTime != null) {
            cacheExpiry.put(key, expiryTime);
        } else {
            cacheExpiry.remove(key);
        }

        markKeyModified(key);
    }

    private static String bulkString(String value) {
        if (value == null) {
            return "$-1\r\n";
        }

        int length = value.getBytes(StandardCharsets.UTF_8).length;
        return "$" + length + "\r\n" + value + "\r\n";
    }

    private static String integer(long value) {
        return ":" + value + "\r\n";
    }

    private static String array(List<String> values) {
        StringBuilder response = new StringBuilder();
        response.append("*").append(values.size()).append("\r\n");

        for (String value : values) {
            response.append(bulkString(value));
        }

        return response.toString();
    }

    // Returns the lowercase hexadecimal SHA-256 digest of a password.
    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));

            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(String.format(java.util.Locale.ROOT, "%02x", b & 0xff));
            }

            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static long[] parseStreamId(String id) {
        String[] parts = id.split("-", -1);

        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid stream ID");
        }

        long millisecondsTime = Long.parseLong(parts[0]);
        long sequenceNumber = Long.parseLong(parts[1]);

        if (millisecondsTime < 0 || sequenceNumber < 0) {
            throw new IllegalArgumentException("Invalid stream ID");
        }

        return new long[]{millisecondsTime, sequenceNumber};
    }

    private static long[] parseRangeBound(String id, boolean isEnd) {
        if (id.equals("-") && !isEnd) {
            return new long[]{0, 0};
        }

        if (id.equals("+") && isEnd) {
            return new long[]{Long.MAX_VALUE, Long.MAX_VALUE};
        }

        String[] parts = id.split("-", -1);

        if (parts.length == 1) {
            long millisecondsTime = Long.parseLong(parts[0]);

            if (millisecondsTime < 0) {
                throw new IllegalArgumentException("Invalid stream ID");
            }

            return new long[]{
                    millisecondsTime,
                    isEnd ? Long.MAX_VALUE : 0
            };
        }

        return parseStreamId(id);
    }

    private static boolean isGreaterStreamId(String newId, String lastId) {
        long[] newParts = parseStreamId(newId);
        long[] lastParts = parseStreamId(lastId);

        if (newParts[0] > lastParts[0]) {
            return true;
        }

        return newParts[0] == lastParts[0]
                && newParts[1] > lastParts[1];
    }

    private static int compareStreamIds(long[] first, long[] second) {
        if (first[0] < second[0]) {
            return -1;
        }

        if (first[0] > second[0]) {
            return 1;
        }

        return Long.compare(first[1], second[1]);
    }

    private static String serializeStreamEntry(Map<String, String> entry) {
        StringBuilder response = new StringBuilder();

        response.append("*2\r\n");
        response.append(bulkString(entry.get("id")));

        int fieldCount = entry.size() - 1;
        response.append("*").append(fieldCount * 2).append("\r\n");

        for (Map.Entry<String, String> field : entry.entrySet()) {
            if (!field.getKey().equals("id")) {
                response.append(bulkString(field.getKey()));
                response.append(bulkString(field.getValue()));
            }
        }

        return response.toString();
    }

    private static String serializeXReadEntry(String key, List<String> entries) {
        StringBuilder response = new StringBuilder();

        response.append("*2\r\n");
        response.append(bulkString(key));
        response.append("*").append(entries.size()).append("\r\n");

        for (String entry : entries) {
            response.append(entry);
        }

        return response.toString();
    }

    private static String buildXReadResponse(
            String[] tokens,
            int keyStart,
            int numberOfStreams
    ) {
        List<String> streamResponses = new ArrayList<>();

        for (int i = 0; i < numberOfStreams; i++) {
            String key = tokens[keyStart + i];
            String requestedId = tokens[keyStart + numberOfStreams + i];

            long[] startId = parseStreamId(requestedId);

            List<Map<String, String>> stream = streams.get(key);

            if (stream == null) {
                continue;
            }

            List<String> matchingEntries = new ArrayList<>();

            synchronized (stream) {
                for (Map<String, String> entry : stream) {
                    try {
                        long[] currentId = parseStreamId(entry.get("id"));

                        if (compareStreamIds(currentId, startId) > 0) {
                            matchingEntries.add(serializeStreamEntry(entry));
                        }
                    } catch (IllegalArgumentException ignored) {
                    }
                }
            }

            if (!matchingEntries.isEmpty()) {
                streamResponses.add(
                        serializeXReadEntry(key, matchingEntries)
                );
            }
        }

        if (streamResponses.isEmpty()) {
            return null;
        }

        StringBuilder response = new StringBuilder();

        response.append("*")
                .append(streamResponses.size())
                .append("\r\n");

        for (String streamResponse : streamResponses) {
            response.append(streamResponse);
        }

        return response.toString();
    }

    // Returns sorted-set members ordered by score, then lexicographically.
    private static List<Map.Entry<String, Double>> getSortedEntries(
            Map<String, Double> sortedSet
    ) {
        List<Map.Entry<String, Double>> entries =
                new ArrayList<>(sortedSet.entrySet());

        entries.sort((first, second) -> {
            int scoreComparison = Double.compare(
                    first.getValue(),
                    second.getValue()
            );

            if (scoreComparison != 0) {
                return scoreComparison;
            }

            return first.getKey().compareTo(second.getKey());
        });

        return entries;
    }

    // Formats scores without unnecessary trailing decimal zeros.
    private static String formatScore(double score) {
        if (score == Math.floor(score)
                && score >= Long.MIN_VALUE
                && score <= Long.MAX_VALUE) {
            return String.valueOf((long) score);
        }

        return String.valueOf(score);
    }

    // Calculates the geospatial score using 26-bit coordinate encoding.
    private static double geohashScore(double longitude, double latitude) {
        long scale = 1L << GEO_STEP;

        long latBits = (long) (
                scale * (latitude - GEO_MIN_LAT)
                        / (GEO_MAX_LAT - GEO_MIN_LAT)
        );

        long lonBits = (long) (
                scale * (longitude - GEO_MIN_LON)
                        / (GEO_MAX_LON - GEO_MIN_LON)
        );

        return interleave(latBits, lonBits);
    }

    // Interleaves latitude and longitude bits into one geospatial score.
    private static long interleave(long latitudeBits, long longitudeBits) {
        long result = 0;

        for (int i = 0; i < GEO_STEP; i++) {
            result |= ((latitudeBits >> i) & 1L) << (2 * i);
            result |= ((longitudeBits >> i) & 1L) << (2 * i + 1);
        }

        return result;
    }

    // Stage #hb5: Decode a geospatial score into longitude and latitude.
    private static double[] decodeGeoScore(double score) {
        long encoded = (long) score;

        long latitudeBits = 0;
        long longitudeBits = 0;

        for (int i = 0; i < GEO_STEP; i++) {
            latitudeBits |= ((encoded >> (2 * i)) & 1L) << i;
            longitudeBits |= ((encoded >> (2 * i + 1)) & 1L) << i;
        }

        long scale = 1L << GEO_STEP;

        double latitudeMin = GEO_MIN_LAT
                + (GEO_MAX_LAT - GEO_MIN_LAT)
                * ((double) latitudeBits / scale);

        double latitudeMax = GEO_MIN_LAT
                + (GEO_MAX_LAT - GEO_MIN_LAT)
                * ((double) (latitudeBits + 1) / scale);

        double longitudeMin = GEO_MIN_LON
                + (GEO_MAX_LON - GEO_MIN_LON)
                * ((double) longitudeBits / scale);

        double longitudeMax = GEO_MIN_LON
                + (GEO_MAX_LON - GEO_MIN_LON)
                * ((double) (longitudeBits + 1) / scale);

        double latitude = (latitudeMin + latitudeMax) / 2.0;
        double longitude = (longitudeMin + longitudeMax) / 2.0;

        return new double[]{longitude, latitude};
    }

    // Stage #ek6: Calculate distance between two coordinates using Haversine.
    private static double calculateDistanceMeters(
            double longitude1,
            double latitude1,
            double longitude2,
            double latitude2
    ) {
        double lat1Radians = Math.toRadians(latitude1);
        double lat2Radians = Math.toRadians(latitude2);

        double deltaLatitude = Math.toRadians(latitude2 - latitude1);
        double deltaLongitude = Math.toRadians(longitude2 - longitude1);

        double sinHalfLatitude = Math.sin(deltaLatitude / 2.0);
        double sinHalfLongitude = Math.sin(deltaLongitude / 2.0);

        double a = sinHalfLatitude * sinHalfLatitude
                + Math.cos(lat1Radians)
                * Math.cos(lat2Radians)
                * sinHalfLongitude
                * sinHalfLongitude;

        // Protect against tiny floating-point errors outside [0, 1].
        a = Math.max(0.0, Math.min(1.0, a));

        double centralAngle = 2.0 * Math.atan2(
                Math.sqrt(a),
                Math.sqrt(1.0 - a)
        );

        return EARTH_RADIUS_METERS * centralAngle;
    }

    private static String executeTransaction() {
        List<String[]> queuedCommands =
                new ArrayList<>(transactionQueue.get());

        inTransaction.remove();
        transactionQueue.remove();

        StringBuilder response = new StringBuilder();

        response.append("*")
                .append(queuedCommands.size())
                .append("\r\n");

        for (String[] queuedCommand : queuedCommands) {
            response.append(handle(queuedCommand));
        }

        return response.toString();
    }

    public static String handle(String[] tokens) {

        if (tokens == null || tokens.length == 0) {
            return "-ERR empty command\r\n";
        }

        String command = tokens[0].toUpperCase();

        // Stage #nm2: Once a password is configured, newly connected clients
        // must authenticate before executing commands. AUTH is always allowed.
        if (!authenticated.get() && !command.equals("AUTH")) {
            return "-NOAUTH Authentication required.\r\n";
        }

        if (command.equals("MULTI")) {
            inTransaction.set(true);
            transactionQueue.set(new ArrayList<>());
            return "+OK\r\n";
        }

        if (command.equals("WATCH")) {
            if (inTransaction.get()) {
                return "-ERR WATCH inside MULTI is not allowed\r\n";
            }

            if (tokens.length < 2) {
                return "-ERR wrong number of arguments for WATCH\r\n";
            }

            Map<String, Long> watched = watchedKeyVersions.get();

            for (int i = 1; i < tokens.length; i++) {
                String key = tokens[i];

                watched.putIfAbsent(
                        key,
                        keyVersions.getOrDefault(key, 0L)
                );
            }

            return "+OK\r\n";
        }

        if (command.equals("UNWATCH")) {
            if (tokens.length != 1) {
                return "-ERR wrong number of arguments for UNWATCH\r\n";
            }

            clearWatchState();
            return "+OK\r\n";
        }

        if (command.equals("EXEC")) {
            if (!inTransaction.get()) {
                return "-ERR EXEC without MULTI\r\n";
            }

            if (hasWatchedKeyChanged()) {
                inTransaction.remove();
                transactionQueue.remove();
                clearWatchState();
                return "*-1\r\n";
            }

            String response = executeTransaction();
            clearWatchState();
            return response;
        }

        if (command.equals("DISCARD")) {
            if (!inTransaction.get()) {
                return "-ERR DISCARD without MULTI\r\n";
            }

            inTransaction.remove();
            transactionQueue.remove();
            clearWatchState();

            return "+OK\r\n";
        }

        if (inTransaction.get()) {
            transactionQueue.get().add(tokens.clone());
            return "+QUEUED\r\n";
        }

        String commandResponse = switch (command) {

            case "PING" -> "+PONG\r\n";

            // Stage #hz3: Check the supplied username and password.
            // This stage validates credentials but does not change connection state.
            case "AUTH" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for AUTH\r\n";
                }

                String username = tokens[1];
                String password = tokens[2];

                if (!username.equals("default")
                        || !defaultUserPasswordHashes.contains(sha256Hex(password))) {
                    yield "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
                }

                // Successful AUTH authenticates this connection only.
                authenticated.set(true);
                yield "+OK\r\n";
            }

            // Stages #jn4, #gx8, #ql6, #pl7, and #uv9: Handle ACL commands.
            case "ACL" -> {
                if (tokens.length < 2) {
                    yield "-ERR wrong number of arguments for ACL command\r\n";
                }

                String aclSubcommand = tokens[1];

                if (aclSubcommand.equalsIgnoreCase("WHOAMI")) {
                    if (tokens.length != 2) {
                        yield "-ERR wrong number of arguments for ACL WHOAMI\r\n";
                    }

                    yield bulkString("default");
                }

                if (aclSubcommand.equalsIgnoreCase("GETUSER")) {
                    if (tokens.length != 3) {
                        yield "-ERR wrong number of arguments for ACL GETUSER\r\n";
                    }

                    if (!tokens[2].equals("default")) {
                        yield "-ERR User does not exist\r\n";
                    }

                    List<String> flags = defaultUserNoPass
                            ? List.of("nopass")
                            : List.of();

                    List<String> passwordHashes =
                            new ArrayList<>(defaultUserPasswordHashes);

                    yield "*4\r\n"
                            + bulkString("flags")
                            + array(flags)
                            + bulkString("passwords")
                            + array(passwordHashes);
                }

                if (aclSubcommand.equalsIgnoreCase("SETUSER")) {
                    if (tokens.length < 4 || !tokens[2].equals("default")) {
                        yield "-ERR wrong number of arguments for ACL SETUSER\r\n";
                    }

                    boolean changed = false;

                    for (int i = 3; i < tokens.length; i++) {
                        String rule = tokens[i];

                        if (rule.startsWith(">")) {
                            String password = rule.substring(1);
                            if (password.isEmpty()) {
                                yield "-ERR ACL password cannot be empty\r\n";
                            }

                            defaultUserPasswordHashes.add(sha256Hex(password));
                            defaultUserNoPass = false;
                            changed = true;
                        } else {
                            yield "-ERR unsupported ACL SETUSER rule\r\n";
                        }
                    }

                    if (!changed) {
                        yield "-ERR ACL SETUSER requires a password rule\r\n";
                    }

                    yield "+OK\r\n";
                }

                yield "-ERR unknown ACL subcommand\r\n";
            }

            case "PUBLISH" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for PUBLISH\r\n";
                }

                String channel = tokens[1];
                String message = tokens[2];
                yield integer(ConnectThread.publishMessage(channel, message));
            }

            case "CONFIG" -> {
                if (tokens.length != 3
                        || !tokens[1].equalsIgnoreCase("GET")) {
                    yield "-ERR wrong number of arguments for CONFIG GET\r\n";
                }

                String parameter = tokens[2].toLowerCase();
                String value;

                switch (parameter) {
                    case "dir" -> value = Main.dir;
                    case "dbfilename" -> value = Main.dbfilename;
                    case "appendonly" -> value = Main.appendonly;
                    case "appenddirname" -> value = Main.appenddirname;
                    case "appendfilename" -> value = Main.appendfilename;
                    case "appendfsync" -> value = Main.appendfsync;

                    default -> {
                        yield "*0\r\n";
                    }
                }

                yield array(List.of(parameter, value));
            }

            case "KEYS" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for KEYS\r\n";
                }

                String pattern = tokens[1];

                if (!pattern.equals("*")) {
                    yield "*0\r\n";
                }

                List<String> keys = new ArrayList<>();

                long currentTime = System.currentTimeMillis();

                for (String key : cache.keySet()) {
                    Long expiry = cacheExpiry.get(key);

                    if (expiry != null && currentTime >= expiry) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                        continue;
                    }

                    keys.add(key);
                }

                keys.addAll(cacheList.keySet());
                keys.addAll(streams.keySet());
                keys.addAll(sortedSets.keySet());

                yield array(keys);
            }

            case "REPLCONF" -> "+OK\r\n";

            case "PSYNC" ->
                    "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n";

            case "WAIT" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for WAIT\r\n";
                }

                int requiredReplicas;
                long timeoutMillis;

                try {
                    requiredReplicas = Integer.parseInt(tokens[1]);
                    timeoutMillis = Long.parseLong(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }

                if (requiredReplicas < 0 || timeoutMillis < 0) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }

                yield integer(
                        ReplicationManager.waitForReplicas(
                                requiredReplicas,
                                timeoutMillis
                        )
                );
            }

            case "INFO" -> {
                String info = "# Replication\r\n"
                        + "role:" + Main.role + "\r\n"
                        + "connected_slaves:0\r\n"
                        + "master_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\n"
                        + "master_repl_offset:0";

                yield bulkString(info);
            }

            case "ECHO" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for ECHO\r\n";
                }

                yield bulkString(tokens[1]);
            }

            case "SET" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for SET\r\n";
                }

                String key = tokens[1];
                String value = tokens[2];

                try {
                    if (tokens.length >= 5 && "PX".equalsIgnoreCase(tokens[3])) {
                        cacheExpiry.put(
                                key,
                                System.currentTimeMillis()
                                        + Long.parseLong(tokens[4])
                        );
                    } else if (tokens.length >= 5
                            && "EX".equalsIgnoreCase(tokens[3])) {
                        cacheExpiry.put(
                                key,
                                System.currentTimeMillis()
                                        + Long.parseLong(tokens[4]) * 1000L
                        );
                    } else {
                        cacheExpiry.remove(key);
                    }
                } catch (NumberFormatException e) {
                    yield "-ERR invalid expire time in SET\r\n";
                }

                cacheList.remove(key);
                streams.remove(key);
                sortedSets.remove(key);
                cache.put(key, value);

                markKeyModified(key);

                yield "+OK\r\n";
            }

            // Stage #bq9: Create and update a bitmap using SETBIT.
            case "SETBIT" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for SETBIT\r\n";
                }

                String key = tokens[1];
                long offset;
                int bit;

                try {
                    offset = Long.parseLong(tokens[2]);
                    bit = Integer.parseInt(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                if (offset < 0) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                if (bit != 0 && bit != 1) {
                    yield "-ERR bit is not an integer or out of range\r\n";
                }

                long byteIndexLong = offset / 8;

                if (byteIndexLong >= Integer.MAX_VALUE) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                int byteIndex = (int) byteIndexLong;

                synchronized (cache) {
                    Long expiry = cacheExpiry.get(key);

                    if (expiry != null
                            && System.currentTimeMillis() >= expiry) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                        expiry = null;
                    }

                    String existingValue = cache.get(key);

                    if (existingValue == null
                            && (cacheList.containsKey(key)
                            || streams.containsKey(key)
                            || sortedSets.containsKey(key))) {
                        yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    }

                    byte[] bytes = existingValue == null
                            ? new byte[0]
                            : existingValue.getBytes(StandardCharsets.ISO_8859_1);

                    if (byteIndex >= bytes.length) {
                        bytes = Arrays.copyOf(bytes, byteIndex + 1);
                    }

                    int mask = 0x80 >> (int) (offset % 8);

                    int originalBit =
                            (bytes[byteIndex] & mask) != 0 ? 1 : 0;

                    if (bit == 1) {
                        bytes[byteIndex] =
                                (byte) (bytes[byteIndex] | mask);
                    } else {
                        bytes[byteIndex] =
                                (byte) (bytes[byteIndex] & ~mask);
                    }

                    cache.put(
                            key,
                            new String(bytes, StandardCharsets.ISO_8859_1)
                    );

                    if (expiry != null) {
                        cacheExpiry.put(key, expiry);
                    }

                    markKeyModified(key);

                    yield integer(originalBit);
                }
            }

            // Stage #qj1: Retrieve a bit from a bitmap using GETBIT.
            case "GETBIT" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for GETBIT\r\n";
                }

                String key = tokens[1];
                long offset;

                try {
                    offset = Long.parseLong(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                if (offset < 0) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                long byteIndexLong = offset / 8;

                if (byteIndexLong >= Integer.MAX_VALUE) {
                    yield "-ERR bit offset is not an integer or out of range\r\n";
                }

                synchronized (cache) {
                    Long expiry = cacheExpiry.get(key);

                    if (expiry != null
                            && System.currentTimeMillis() >= expiry) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                    }

                    String existingValue = cache.get(key);

                    if (existingValue == null
                            && (cacheList.containsKey(key)
                            || streams.containsKey(key)
                            || sortedSets.containsKey(key))) {
                        yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    }

                    if (existingValue == null) {
                        yield integer(0);
                    }

                    byte[] bytes =
                            existingValue.getBytes(StandardCharsets.ISO_8859_1);

                    int byteIndex = (int) byteIndexLong;

                    if (byteIndex >= bytes.length) {
                        yield integer(0);
                    }

                    int mask = 0x80 >> (int) (offset % 8);

                    int bit = (bytes[byteIndex] & mask) != 0 ? 1 : 0;

                    yield integer(bit);
                }
            }

            case "GET" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for GET\r\n";
                }

                String key = tokens[1];
                Long expiry = cacheExpiry.get(key);

                if (expiry != null && System.currentTimeMillis() >= expiry) {
                    cache.remove(key);
                    cacheExpiry.remove(key);
                }

                String value = cache.get(key);

                yield value == null ? "$-1\r\n" : bulkString(value);
            }

            // Stage #yf6: Return the length of a string in bytes.
            case "STRLEN" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for STRLEN\r\n";
                }

                String key = tokens[1];

                Long expiry = cacheExpiry.get(key);

                if (expiry != null && System.currentTimeMillis() >= expiry) {
                    cache.remove(key);
                    cacheExpiry.remove(key);
                }

                String value = cache.get(key);

                if (value == null) {
                    if (cacheList.containsKey(key)
                            || streams.containsKey(key)
                            || sortedSets.containsKey(key)) {
                        yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    }

                    yield integer(0);
                }

                yield integer(value.length());
            }

            // Stage #nx3: Count the number of set bits in a bitmap.
            case "BITCOUNT" -> {
                if (tokens.length != 2 && tokens.length != 4) {
                    yield "-ERR wrong number of arguments for BITCOUNT\r\n";
                }

                String key = tokens[1];

                int start = 0;
                int end = Integer.MAX_VALUE;

                if (tokens.length == 4) {
                    try {
                        start = Integer.parseInt(tokens[2]);
                        end = Integer.parseInt(tokens[3]);
                    } catch (NumberFormatException e) {
                        yield "-ERR value is not an integer or out of range\r\n";
                    }

                    if (start < 0 || end < 0) {
                        yield "-ERR value is out of range\r\n";
                    }
                }

                synchronized (cache) {
                    Long expiry = cacheExpiry.get(key);

                    if (expiry != null
                            && System.currentTimeMillis() >= expiry) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                    }

                    String value = cache.get(key);

                    if (value == null) {
                        if (cacheList.containsKey(key)
                                || streams.containsKey(key)
                                || sortedSets.containsKey(key)) {
                            yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                        }

                        yield integer(0);
                    }

                    byte[] bytes =
                            value.getBytes(StandardCharsets.ISO_8859_1);

                    int actualEnd = Math.min(end, bytes.length - 1);

                    if (start >= bytes.length || start > actualEnd) {
                        yield integer(0);
                    }

                    int count = 0;

                    for (int i = start; i <= actualEnd; i++) {
                        count += Integer.bitCount(bytes[i] & 0xFF);
                    }

                    yield integer(count);
                }
            }

            // Stages #hv4, #dk2 and #fr8: BITOP AND and OR.
            case "BITOP" -> {
                if (tokens.length != 5) {
                    yield "-ERR wrong number of arguments for BITOP\r\n";
                }

                String operation = tokens[1].toUpperCase();
                String destination = tokens[2];
                String source1 = tokens[3];
                String source2 = tokens[4];

                if (!operation.equals("AND") && !operation.equals("OR")) {
                    yield "-ERR unsupported BITOP operation\r\n";
                }

                synchronized (cache) {
                    long currentTime = System.currentTimeMillis();

                    Long expiry1 = cacheExpiry.get(source1);
                    if (expiry1 != null && currentTime >= expiry1) {
                        cache.remove(source1);
                        cacheExpiry.remove(source1);
                    }

                    Long expiry2 = cacheExpiry.get(source2);
                    if (expiry2 != null && currentTime >= expiry2) {
                        cache.remove(source2);
                        cacheExpiry.remove(source2);
                    }

                    if ((!cache.containsKey(source1)
                            && (cacheList.containsKey(source1)
                            || streams.containsKey(source1)
                            || sortedSets.containsKey(source1)))
                            || (!cache.containsKey(source2)
                            && (cacheList.containsKey(source2)
                            || streams.containsKey(source2)
                            || sortedSets.containsKey(source2)))) {
                        yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    }

                    String value1 = cache.get(source1);
                    String value2 = cache.get(source2);

                    byte[] bytes1 = value1 == null
                            ? new byte[0]
                            : value1.getBytes(StandardCharsets.ISO_8859_1);

                    byte[] bytes2 = value2 == null
                            ? new byte[0]
                            : value2.getBytes(StandardCharsets.ISO_8859_1);

                    int resultLength = Math.max(bytes1.length, bytes2.length);
                    byte[] result = new byte[resultLength];

                    for (int i = 0; i < resultLength; i++) {
                        int first = i < bytes1.length
                                ? bytes1[i] & 0xFF
                                : 0;

                        int second = i < bytes2.length
                                ? bytes2[i] & 0xFF
                                : 0;

                        int combined;

                        if (operation.equals("AND")) {
                            combined = first & second;
                        } else {
                            combined = first | second;
                        }

                        result[i] = (byte) combined;
                    }

                    cacheList.remove(destination);
                    streams.remove(destination);
                    sortedSets.remove(destination);
                    cacheExpiry.remove(destination);

                    cache.put(
                            destination,
                            new String(result, StandardCharsets.ISO_8859_1)
                    );

                    markKeyModified(destination);

                    yield integer(resultLength);
                }
            }

            case "INCR" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for INCR\r\n";
                }

                String key = tokens[1];

                synchronized (cache) {
                    Long expiry = cacheExpiry.get(key);

                    if (expiry != null && System.currentTimeMillis() >= expiry) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                    }

                    String value = cache.get(key);

                    try {
                        long number = (value == null)
                                ? 0L
                                : Long.parseLong(value);

                        number++;

                        cache.put(key, String.valueOf(number));

                        markKeyModified(key);

                        yield integer(number);

                    } catch (NumberFormatException e) {
                        yield "-ERR value is not an integer or out of range\r\n";
                    }
                }
            }

            // Sorted set creation and member updates.
            case "ZADD" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for ZADD\r\n";
                }

                String key = tokens[1];
                double score;

                try {
                    score = Double.parseDouble(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not a valid float\r\n";
                }

                if (!Double.isFinite(score)) {
                    yield "-ERR value is not a valid float\r\n";
                }

                synchronized (sortedSets) {
                    Map<String, Double> sortedSet = sortedSets.get(key);

                    if (sortedSet == null) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                        cacheList.remove(key);
                        streams.remove(key);

                        sortedSet = new ConcurrentHashMap<>();
                        sortedSets.put(key, sortedSet);
                    }

                    boolean isNewMember =
                            !sortedSet.containsKey(tokens[3]);

                    sortedSet.put(tokens[3], score);

                    markKeyModified(key);

                    yield integer(isNewMember ? 1 : 0);
                }
            }

            // Stage #cr3: Calculate and store the geospatial score.
            case "GEOADD" -> {
                if (tokens.length != 5) {
                    yield "-ERR wrong number of arguments for GEOADD\r\n";
                }

                String key = tokens[1];
                double longitude;
                double latitude;

                try {
                    longitude = Double.parseDouble(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR invalid longitude\r\n";
                }

                if (!Double.isFinite(longitude)
                        || longitude < GEO_MIN_LON
                        || longitude > GEO_MAX_LON) {
                    yield "-ERR invalid longitude\r\n";
                }

                try {
                    latitude = Double.parseDouble(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR invalid latitude\r\n";
                }

                if (!Double.isFinite(latitude)
                        || latitude < GEO_MIN_LAT
                        || latitude > GEO_MAX_LAT) {
                    yield "-ERR invalid latitude\r\n";
                }

                String member = tokens[4];

                double score = geohashScore(longitude, latitude);

                synchronized (sortedSets) {
                    Map<String, Double> sortedSet = sortedSets.get(key);

                    if (sortedSet == null) {
                        cache.remove(key);
                        cacheExpiry.remove(key);
                        cacheList.remove(key);
                        streams.remove(key);

                        sortedSet = new ConcurrentHashMap<>();
                        sortedSets.put(key, sortedSet);
                    }

                    boolean isNewMember = !sortedSet.containsKey(member);

                    sortedSet.put(member, score);

                    markKeyModified(key);

                    yield integer(isNewMember ? 1 : 0);
                }
            }

            // Stages #xg4 and #hb5: Return decoded coordinates for members.
            case "GEOPOS" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for GEOPOS\r\n";
                }

                String key = tokens[1];
                Map<String, Double> sortedSet = sortedSets.get(key);

                StringBuilder response = new StringBuilder();
                int numberOfMembers = tokens.length - 2;

                response.append("*")
                        .append(numberOfMembers)
                        .append("\r\n");

                for (int i = 2; i < tokens.length; i++) {
                    String member = tokens[i];

                    Double score = sortedSet == null
                            ? null
                            : sortedSet.get(member);

                    if (score == null) {
                        response.append("*-1\r\n");
                        continue;
                    }

                    double[] coordinates = decodeGeoScore(score);

                    String longitude = String.valueOf(coordinates[0]);
                    String latitude = String.valueOf(coordinates[1]);

                    response.append("*2\r\n");
                    response.append(bulkString(longitude));
                    response.append(bulkString(latitude));
                }

                yield response.toString();
            }

            // Stage #ek6: Calculate distance between two geospatial members.
            case "GEODIST" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for GEODIST\r\n";
                }

                String key = tokens[1];
                String firstMember = tokens[2];
                String secondMember = tokens[3];

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield "$-1\r\n";
                }

                Double firstScore = sortedSet.get(firstMember);
                Double secondScore = sortedSet.get(secondMember);

                if (firstScore == null || secondScore == null) {
                    yield "$-1\r\n";
                }

                double[] firstCoordinates = decodeGeoScore(firstScore);
                double[] secondCoordinates = decodeGeoScore(secondScore);

                double distance = calculateDistanceMeters(
                        firstCoordinates[0],
                        firstCoordinates[1],
                        secondCoordinates[0],
                        secondCoordinates[1]
                );

                String formattedDistance =
                        String.format(java.util.Locale.US, "%.4f", distance);

                yield bulkString(formattedDistance);
            }

            // Stage #rm9: Search for geospatial members within a radius.
            case "GEOSEARCH" -> {
                if (tokens.length != 8
                        || !tokens[2].equalsIgnoreCase("FROMLONLAT")
                        || !tokens[5].equalsIgnoreCase("BYRADIUS")) {
                    yield "-ERR syntax error\r\n";
                }

                String key = tokens[1];
                double longitude;
                double latitude;
                double radius;

                try {
                    longitude = Double.parseDouble(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR invalid longitude\r\n";
                }

                if (!Double.isFinite(longitude)
                        || longitude < GEO_MIN_LON
                        || longitude > GEO_MAX_LON) {
                    yield "-ERR invalid longitude\r\n";
                }

                try {
                    latitude = Double.parseDouble(tokens[4]);
                } catch (NumberFormatException e) {
                    yield "-ERR invalid latitude\r\n";
                }

                if (!Double.isFinite(latitude)
                        || latitude < GEO_MIN_LAT
                        || latitude > GEO_MAX_LAT) {
                    yield "-ERR invalid latitude\r\n";
                }

                try {
                    radius = Double.parseDouble(tokens[6]);
                } catch (NumberFormatException e) {
                    yield "-ERR invalid radius\r\n";
                }

                if (!Double.isFinite(radius) || radius < 0.0) {
                    yield "-ERR invalid radius\r\n";
                }

                String unit = tokens[7].toLowerCase(java.util.Locale.ROOT);
                double radiusInMeters;

                if (unit.equals("m")) {
                    radiusInMeters = radius;
                } else if (unit.equals("km")) {
                    radiusInMeters = radius * 1000.0;
                } else if (unit.equals("mi")) {
                    radiusInMeters = radius * 1609.344;
                } else if (unit.equals("ft")) {
                    radiusInMeters = radius * 0.3048;
                } else {
                    yield "-ERR unsupported unit provided. please use M, KM, FT, or MI\r\n";
                }

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    if (cache.containsKey(key)
                            || cacheList.containsKey(key)
                            || streams.containsKey(key)) {
                        yield "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    }

                    yield "*0\r\n";
                }

                List<String> matchingMembers = new ArrayList<>();

                synchronized (sortedSet) {
                    for (Map.Entry<String, Double> entry : sortedSet.entrySet()) {
                        double[] coordinates = decodeGeoScore(entry.getValue());

                        double distance = calculateDistanceMeters(
                                longitude,
                                latitude,
                                coordinates[0],
                                coordinates[1]
                        );

                        if (distance <= radiusInMeters) {
                            matchingMembers.add(entry.getKey());
                        }
                    }
                }

                yield array(matchingMembers);
            }

            // Remove one or more sorted-set members.
            case "ZREM" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for ZREM\r\n";
                }

                String key = tokens[1];
                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield integer(0);
                }

                int removedCount = 0;

                synchronized (sortedSet) {
                    for (int i = 2; i < tokens.length; i++) {
                        if (sortedSet.remove(tokens[i]) != null) {
                            removedCount++;
                        }
                    }
                }

                if (removedCount > 0) {
                    markKeyModified(key);
                }

                yield integer(removedCount);
            }

            // Retrieve member rank.
            case "ZRANK" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for ZRANK\r\n";
                }

                String key = tokens[1];
                String member = tokens[2];

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield "$-1\r\n";
                }

                synchronized (sortedSet) {
                    if (!sortedSet.containsKey(member)) {
                        yield "$-1\r\n";
                    }

                    List<Map.Entry<String, Double>> entries =
                            getSortedEntries(sortedSet);

                    int rank = 0;

                    for (Map.Entry<String, Double> entry : entries) {
                        if (entry.getKey().equals(member)) {
                            yield integer(rank);
                        }

                        rank++;
                    }
                }

                yield "$-1\r\n";
            }

            // ZRANGE with positive and negative indexes.
            case "ZRANGE" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for ZRANGE\r\n";
                }

                String key = tokens[1];

                int start;
                int stop;

                try {
                    start = Integer.parseInt(tokens[2]);
                    stop = Integer.parseInt(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield "*0\r\n";
                }

                synchronized (sortedSet) {
                    List<Map.Entry<String, Double>> entries =
                            getSortedEntries(sortedSet);

                    int size = entries.size();

                    if (start < 0) {
                        start = Math.max(0, size + start);
                    }

                    if (stop < 0) {
                        stop = Math.max(0, size + stop);
                    }

                    if (start >= size || start > stop) {
                        yield "*0\r\n";
                    }

                    int end = Math.min(stop, size - 1);

                    List<String> members = new ArrayList<>();

                    for (int i = start; i <= end; i++) {
                        members.add(entries.get(i).getKey());
                    }

                    yield array(members);
                }
            }

            // Count sorted-set members.
            case "ZCARD" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for ZCARD\r\n";
                }

                String key = tokens[1];

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield integer(0);
                }

                yield integer(sortedSet.size());
            }

            // Retrieve member score.
            case "ZSCORE" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for ZSCORE\r\n";
                }

                String key = tokens[1];
                String member = tokens[2];

                Map<String, Double> sortedSet = sortedSets.get(key);

                if (sortedSet == null) {
                    yield "$-1\r\n";
                }

                Double score = sortedSet.get(member);

                if (score == null) {
                    yield "$-1\r\n";
                }

                yield bulkString(formatScore(score));
            }

            case "TYPE" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for TYPE\r\n";
                }

                String key = tokens[1];
                Long expiry = cacheExpiry.get(key);

                if (expiry != null && System.currentTimeMillis() >= expiry) {
                    cache.remove(key);
                    cacheExpiry.remove(key);
                }

                if (cache.containsKey(key)) {
                    yield "+string\r\n";
                }

                if (cacheList.containsKey(key)) {
                    yield "+list\r\n";
                }

                if (streams.containsKey(key)) {
                    yield "+stream\r\n";
                }

                if (sortedSets.containsKey(key)) {
                    yield "+zset\r\n";
                }

                yield "+none\r\n";
            }

            case "RPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for RPUSH\r\n";
                }

                String key = tokens[1];

                cache.remove(key);
                cacheExpiry.remove(key);
                streams.remove(key);
                sortedSets.remove(key);

                LinkedBlockingDeque<String> list =
                        cacheList.computeIfAbsent(
                                key,
                                k -> new LinkedBlockingDeque<>()
                        );

                int size;

                synchronized (list) {
                    for (int i = 2; i < tokens.length; i++) {
                        list.addLast(tokens[i]);
                    }

                    size = list.size();

                    list.notifyAll();
                }

                markKeyModified(key);

                yield integer(size);
            }

            case "LPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for LPUSH\r\n";
                }

                String key = tokens[1];

                cache.remove(key);
                cacheExpiry.remove(key);
                streams.remove(key);
                sortedSets.remove(key);

                LinkedBlockingDeque<String> list =
                        cacheList.computeIfAbsent(
                                key,
                                k -> new LinkedBlockingDeque<>()
                        );

                int size;

                synchronized (list) {
                    for (int i = 2; i < tokens.length; i++) {
                        list.addFirst(tokens[i]);
                    }

                    size = list.size();

                    list.notifyAll();
                }

                markKeyModified(key);

                yield integer(size);
            }

            case "LLEN" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for LLEN\r\n";
                }

                LinkedBlockingDeque<String> list = cacheList.get(tokens[1]);

                yield integer(list == null ? 0 : list.size());
            }

            case "LPOP" -> {
                if (tokens.length != 2 && tokens.length != 3) {
                    yield "-ERR wrong number of arguments for LPOP\r\n";
                }

                LinkedBlockingDeque<String> list = cacheList.get(tokens[1]);

                if (list == null) {
                    yield tokens.length == 3 ? "*0\r\n" : "$-1\r\n";
                }

                if (tokens.length == 2) {
                    String value = list.pollFirst();

                    if (value != null) {
                        markKeyModified(tokens[1]);
                    }

                    yield value == null ? "$-1\r\n" : bulkString(value);
                }

                int count;

                try {
                    count = Integer.parseInt(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer\r\n";
                }

                if (count <= 0) {
                    yield "-ERR count must be positive\r\n";
                }

                List<String> removed = new ArrayList<>();

                for (int i = 0; i < count; i++) {
                    String value = list.pollFirst();

                    if (value == null) {
                        break;
                    }

                    removed.add(value);
                }

                if (!removed.isEmpty()) {
                    markKeyModified(tokens[1]);
                }

                yield array(removed);
            }

            case "LRANGE" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for LRANGE\r\n";
                }

                String key = tokens[1];

                int start;
                int end;

                try {
                    start = Integer.parseInt(tokens[2]);
                    end = Integer.parseInt(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer\r\n";
                }

                LinkedBlockingDeque<String> list = cacheList.get(key);

                if (list == null) {
                    yield "*0\r\n";
                }

                List<String> snapshot = new ArrayList<>(list);
                int size = snapshot.size();

                if (start < 0) {
                    start += size;
                }

                if (end < 0) {
                    end += size;
                }

                start = Math.max(0, start);
                end = Math.min(end, size - 1);

                if (start > end || start >= size) {
                    yield "*0\r\n";
                }

                yield array(snapshot.subList(start, end + 1));
            }

            case "BLPOP" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for BLPOP\r\n";
                }

                String key = tokens[1];
                double timeoutSeconds;

                try {
                    timeoutSeconds = Double.parseDouble(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR timeout is not a number\r\n";
                }

                if (!Double.isFinite(timeoutSeconds) || timeoutSeconds < 0) {
                    yield "-ERR timeout must be a non-negative number\r\n";
                }

                LinkedBlockingDeque<String> list =
                        cacheList.computeIfAbsent(
                                key,
                                k -> new LinkedBlockingDeque<>()
                        );

                long timeoutNanos =
                        (long) (timeoutSeconds * 1_000_000_000L);

                long startTime = System.nanoTime();
                String value = null;

                synchronized (list) {
                    while (true) {

                        value = list.pollFirst();

                        if (value != null) {
                            break;
                        }

                        if (timeoutSeconds == 0) {
                            try {
                                list.wait();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                yield "*-1\r\n";
                            }

                            continue;
                        }

                        long elapsedNanos = System.nanoTime() - startTime;
                        long remainingNanos = timeoutNanos - elapsedNanos;

                        if (remainingNanos <= 0) {
                            yield "*-1\r\n";
                        }

                        long waitMillis =
                                TimeUnit.NANOSECONDS.toMillis(remainingNanos);

                        int waitNanos = (int) (
                                remainingNanos
                                        - TimeUnit.MILLISECONDS.toNanos(waitMillis)
                        );

                        try {
                            list.wait(waitMillis, waitNanos);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            yield "*-1\r\n";
                        }
                    }
                }

                markKeyModified(key);

                yield array(List.of(key, value));
            }

            case "XADD" -> {
                if (tokens.length < 5 || tokens.length % 2 == 0) {
                    yield "-ERR wrong number of arguments for XADD\r\n";
                }

                String key = tokens[1];
                String entryId = tokens[2];

                cache.remove(key);
                cacheExpiry.remove(key);
                cacheList.remove(key);
                sortedSets.remove(key);

                List<Map<String, String>> stream =
                        streams.computeIfAbsent(
                                key,
                                k -> new ArrayList<>()
                        );

                synchronized (stream) {
                    try {
                        if (entryId.equals("*")) {
                            long millisecondsTime = System.currentTimeMillis();
                            long sequenceNumber = 0;

                            if (!stream.isEmpty()) {
                                String lastId =
                                        stream.get(stream.size() - 1).get("id");

                                long[] lastParts = parseStreamId(lastId);

                                if (millisecondsTime <= lastParts[0]) {
                                    millisecondsTime = lastParts[0];
                                    sequenceNumber = lastParts[1] + 1;
                                }
                            }

                            entryId = millisecondsTime + "-" + sequenceNumber;

                        } else if (entryId.endsWith("-*")) {
                            String millisecondsPart =
                                    entryId.substring(0, entryId.length() - 2);

                            long millisecondsTime =
                                    Long.parseLong(millisecondsPart);

                            if (millisecondsTime < 0) {
                                yield "-ERR Invalid stream ID\r\n";
                            }

                            long sequenceNumber =
                                    millisecondsTime == 0 ? 1 : 0;

                            if (!stream.isEmpty()) {
                                String lastId =
                                        stream.get(stream.size() - 1).get("id");

                                long[] lastParts = parseStreamId(lastId);

                                if (lastParts[0] == millisecondsTime) {
                                    sequenceNumber = lastParts[1] + 1;
                                }
                            }

                            entryId = millisecondsTime + "-" + sequenceNumber;
                        }

                        long[] newParts = parseStreamId(entryId);

                        if (newParts[0] == 0 && newParts[1] == 0) {
                            yield "-ERR The ID specified in XADD must be greater than 0-0\r\n";
                        }

                        if (!stream.isEmpty()) {
                            String lastId =
                                    stream.get(stream.size() - 1).get("id");

                            if (!isGreaterStreamId(entryId, lastId)) {
                                yield "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                            }
                        }

                    } catch (IllegalArgumentException e) {
                        yield "-ERR Invalid stream ID\r\n";
                    }

                    Map<String, String> entry = new LinkedHashMap<>();
                    entry.put("id", entryId);

                    for (int i = 3; i < tokens.length; i += 2) {
                        entry.put(tokens[i], tokens[i + 1]);
                    }

                    stream.add(entry);

                    markKeyModified(key);
                }

                synchronized (STREAMS_MONITOR) {
                    STREAMS_MONITOR.notifyAll();
                }

                yield bulkString(entryId);
            }

            case "XRANGE" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for XRANGE\r\n";
                }

                String key = tokens[1];

                long[] startId;
                long[] endId;

                try {
                    startId = parseRangeBound(tokens[2], false);
                    endId = parseRangeBound(tokens[3], true);
                } catch (IllegalArgumentException e) {
                    yield "-ERR Invalid stream ID\r\n";
                }

                if (compareStreamIds(startId, endId) > 0) {
                    yield "*0\r\n";
                }

                List<Map<String, String>> stream = streams.get(key);

                if (stream == null) {
                    yield "*0\r\n";
                }

                List<String> matchingEntries = new ArrayList<>();

                synchronized (stream) {
                    for (Map<String, String> entry : stream) {
                        long[] currentId;

                        try {
                            currentId = parseStreamId(entry.get("id"));
                        } catch (IllegalArgumentException e) {
                            continue;
                        }

                        if (compareStreamIds(currentId, startId) >= 0
                                && compareStreamIds(currentId, endId) <= 0) {
                            matchingEntries.add(serializeStreamEntry(entry));
                        }
                    }
                }

                StringBuilder response = new StringBuilder();

                response.append("*")
                        .append(matchingEntries.size())
                        .append("\r\n");

                for (String entry : matchingEntries) {
                    response.append(entry);
                }

                yield response.toString();
            }

            case "XREAD" -> {
                boolean blocking = false;
                long timeoutMillis = 0;
                int streamsIndex;

                if (tokens.length >= 2
                        && tokens[1].equalsIgnoreCase("BLOCK")) {

                    blocking = true;

                    if (tokens.length < 6) {
                        yield "-ERR wrong number of arguments for XREAD\r\n";
                    }

                    try {
                        timeoutMillis = Long.parseLong(tokens[2]);
                    } catch (NumberFormatException e) {
                        yield "-ERR timeout is not an integer or out of range\r\n";
                    }

                    if (timeoutMillis < 0) {
                        yield "-ERR timeout is negative\r\n";
                    }

                    streamsIndex = 3;

                } else {
                    streamsIndex = 1;
                }

                if (tokens.length <= streamsIndex
                        || !tokens[streamsIndex].equalsIgnoreCase("STREAMS")) {
                    yield "-ERR wrong number of arguments for XREAD\r\n";
                }

                int keyStart = streamsIndex + 1;
                int remainingArguments = tokens.length - keyStart;

                if (remainingArguments < 2 || remainingArguments % 2 != 0) {
                    yield "-ERR wrong number of arguments for XREAD\r\n";
                }

                int numberOfStreams = remainingArguments / 2;
                String[] readTokens = tokens.clone();

                try {
                    for (int i = 0; i < numberOfStreams; i++) {
                        int idIndex = keyStart + numberOfStreams + i;
                        String requestedId = readTokens[idIndex];

                        if (requestedId.equals("$")) {
                            String key = readTokens[keyStart + i];

                            List<Map<String, String>> stream = streams.get(key);
                            String lastId = "0-0";

                            if (stream != null) {
                                synchronized (stream) {
                                    if (!stream.isEmpty()) {
                                        lastId = stream.get(
                                                stream.size() - 1
                                        ).get("id");
                                    }
                                }
                            }

                            readTokens[idIndex] = lastId;
                        }

                        parseStreamId(readTokens[idIndex]);
                    }

                } catch (IllegalArgumentException e) {
                    yield "-ERR Invalid stream ID\r\n";
                }

                if (!blocking) {
                    try {
                        String response = buildXReadResponse(
                                readTokens,
                                keyStart,
                                numberOfStreams
                        );

                        yield response == null ? "*0\r\n" : response;

                    } catch (IllegalArgumentException e) {
                        yield "-ERR Invalid stream ID\r\n";
                    }
                }

                long timeoutNanos =
                        TimeUnit.MILLISECONDS.toNanos(timeoutMillis);

                long startTime = System.nanoTime();

                synchronized (STREAMS_MONITOR) {
                    while (true) {
                        String response;

                        try {
                            response = buildXReadResponse(
                                    readTokens,
                                    keyStart,
                                    numberOfStreams
                            );
                        } catch (IllegalArgumentException e) {
                            yield "-ERR Invalid stream ID\r\n";
                        }

                        if (response != null) {
                            yield response;
                        }

                        if (timeoutMillis == 0) {
                            try {
                                STREAMS_MONITOR.wait();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                yield "-ERR operation interrupted\r\n";
                            }

                            continue;
                        }

                        long elapsedNanos = System.nanoTime() - startTime;
                        long remainingNanos = timeoutNanos - elapsedNanos;

                        if (remainingNanos <= 0) {
                            yield "*-1\r\n";
                        }

                        long waitMillis =
                                TimeUnit.NANOSECONDS.toMillis(remainingNanos);

                        int waitNanos = (int) (
                                remainingNanos
                                        - TimeUnit.MILLISECONDS.toNanos(waitMillis)
                        );

                        try {
                            STREAMS_MONITOR.wait(waitMillis, waitNanos);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            yield "-ERR operation interrupted\r\n";
                        }
                    }
                }
            }

            default -> "-ERR unknown command\r\n";
        };

        // Successful writes are appended and replicated only during normal operation.
        // During AOF replay, the commands must only update the in-memory data.
        if (isSuccessfulWrite(command, commandResponse)
                && "master".equals(Main.role)
                && !Main.replayingAof) {

            if ("yes".equalsIgnoreCase(Main.appendonly)) {
                try {
                    Main.appendToAof(tokens);
                } catch (java.io.IOException e) {
                    System.err.println(
                            "AOF write failed: " + e.getMessage()
                    );

                    return "-ERR failed to write command to AOF\r\n";
                }
            }

            ReplicationManager.propagate(tokens);
        }

        return commandResponse;
    }

    private static boolean isSuccessfulWrite(String command, String response) {

        if (response.startsWith("-")) {
            return false;
        }

        return switch (command) {
            case "SET", "SETBIT", "BITOP", "INCR", "RPUSH", "LPUSH",
                 "XADD", "ZADD", "ZREM", "GEOADD" -> true;

            case "ACL" -> response.equals("+OK\r\n");

            case "LPOP", "BLPOP" ->
                    !response.equals("$-1\r\n")
                            && !response.equals("*0\r\n")
                            && !response.equals("*-1\r\n");

            default -> false;
        };
    }
}