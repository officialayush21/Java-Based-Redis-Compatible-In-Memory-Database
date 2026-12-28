package main.java;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

public class RedisRdbLoader {

    private static final int EOF = 0xFF;
    private static final int SELECT_DB = 0xFE;
    private static final int EXPIRE_SECONDS = 0xFD;
    private static final int EXPIRE_MILLISECONDS = 0xFC;
    private static final int RESIZE_DB = 0xFB;
    private static final int AUX = 0xFA;

    public static void load(String directory, String filename) {

        Path path = Path.of(directory, filename);

        if (!Files.exists(path)) {
            System.out.println("RDB file not found. Starting with empty database.");
            return;
        }

        try (InputStream input = Files.newInputStream(path)) {

            byte[] header = input.readNBytes(9);

            if (header.length != 9
                    || !new String(header, 0, 5).equals("REDIS")) {
                throw new IOException("Invalid RDB file header");
            }

            while (true) {

                int opcode = input.read();

                if (opcode == -1 || opcode == EOF) {
                    break;
                }

                if (opcode == AUX) {
                    readString(input);
                    readString(input);
                    continue;
                }

                if (opcode == SELECT_DB) {
                    readLength(input);
                    continue;
                }

                if (opcode == RESIZE_DB) {
                    readLength(input);
                    readLength(input);
                    continue;
                }

                Long expiryTime = null;

                if (opcode == EXPIRE_SECONDS) {
                    expiryTime = readLittleEndian(input, 4) * 1000L;
                    opcode = input.read();

                } else if (opcode == EXPIRE_MILLISECONDS) {
                    expiryTime = readLittleEndian(input, 8);
                    opcode = input.read();
                }

                if (opcode == -1 || opcode == EOF) {
                    break;
                }

                // Redis string value type.
                if (opcode == 0) {

                    String key = readString(input);
                    String value = readString(input);

                    if (expiryTime == null
                            || expiryTime > System.currentTimeMillis()) {

                        CommandHandler.loadRdbEntry(
                                key,
                                value,
                                expiryTime
                        );
                    }

                } else {
                    throw new IOException(
                            "Unsupported RDB value type: " + opcode
                    );
                }
            }

            System.out.println("RDB file loaded successfully.");

        } catch (IOException e) {
            System.err.println("Error loading RDB file: " + e.getMessage());
        }
    }

    private static String readString(InputStream input)
            throws IOException {

        int firstByte = input.read();

        if (firstByte == -1) {
            throw new IOException("Unexpected end of RDB file");
        }

        int encoding = (firstByte & 0xC0) >> 6;

        if (encoding == 0) {
            int length = firstByte & 0x3F;
            return readRawString(input, length);
        }

        if (encoding == 1) {
            int secondByte = input.read();

            if (secondByte == -1) {
                throw new IOException("Unexpected end of RDB file");
            }

            int length = ((firstByte & 0x3F) << 8) | secondByte;

            return readRawString(input, length);
        }

        if (encoding == 2) {

            if ((firstByte & 0x3F) == 0) {
                long length = readBigEndian(input, 4);

                if (length > Integer.MAX_VALUE) {
                    throw new IOException("RDB string too large");
                }

                return readRawString(input, (int) length);
            }

            throw new IOException("Unsupported RDB length encoding");
        }

        // Special encoded string.
        int specialEncoding = firstByte & 0x3F;

        return switch (specialEncoding) {

            case 0 -> String.valueOf((byte) input.read());

            case 1 -> String.valueOf(
                    (short) readLittleEndian(input, 2)
            );

            case 2 -> String.valueOf(
                    (int) readLittleEndian(input, 4)
            );

            default -> throw new IOException(
                    "Unsupported RDB string encoding: " + specialEncoding
            );
        };
    }

    private static String readRawString(InputStream input, int length)
            throws IOException {

        if (length < 0) {
            throw new IOException("Invalid RDB string length");
        }

        byte[] bytes = input.readNBytes(length);

        if (bytes.length != length) {
            throw new IOException("Unexpected end of RDB file");
        }

        return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
    }

    private static long readLength(InputStream input)
            throws IOException {

        int firstByte = input.read();

        if (firstByte == -1) {
            throw new IOException("Unexpected end of RDB file");
        }

        int encoding = (firstByte & 0xC0) >> 6;

        if (encoding == 0) {
            return firstByte & 0x3F;
        }

        if (encoding == 1) {

            int secondByte = input.read();

            if (secondByte == -1) {
                throw new IOException("Unexpected end of RDB file");
            }

            return ((firstByte & 0x3F) << 8) | secondByte;
        }

        if (encoding == 2 && (firstByte & 0x3F) == 0) {
            return readBigEndian(input, 4);
        }

        throw new IOException("Unsupported RDB length encoding");
    }

    private static long readBigEndian(InputStream input, int bytes)
            throws IOException {

        long result = 0;

        for (int i = 0; i < bytes; i++) {

            int value = input.read();

            if (value == -1) {
                throw new IOException("Unexpected end of RDB file");
            }

            result = (result << 8) | value;
        }

        return result;
    }

    private static long readLittleEndian(InputStream input, int bytes)
            throws IOException {

        long result = 0;

        for (int i = 0; i < bytes; i++) {

            int value = input.read();

            if (value == -1) {
                throw new IOException("Unexpected end of RDB file");
            }

            result |= ((long) value) << (8 * i);
        }

        return result;
    }
}
