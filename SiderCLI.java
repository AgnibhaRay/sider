import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Java driver ({@link SiderClient}) and interactive client for the Sider database.
 *
 * <p>No dependencies, Java 17. Speaks RESP2, so keys and values may contain any
 * bytes, including newlines. Text is always UTF-8. Every failure throws a
 * {@link SiderException}; no method reports an error by returning it.
 */
public class SiderCLI {

    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 4000;
    private static final int DEFAULT_TIMEOUT_MILLIS = 5000;

    /** The server rejected a command, or a value could not be decoded. */
    public static class SiderException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public SiderException(String message) {
            super(message);
        }

        public SiderException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** The server could not be reached, or the connection failed mid-command. */
    public static class SiderConnectionException extends SiderException {
        private static final long serialVersionUID = 1L;

        public SiderConnectionException(String message, Throwable cause) {
            super(message, cause);
        }

        public boolean isTimeout() {
            return getCause() instanceof SocketTimeoutException;
        }
    }

    /** The server requires a token, or refused the one supplied. */
    public static class SiderAuthException extends SiderException {
        private static final long serialVersionUID = 1L;

        public SiderAuthException(String message) {
            super(message);
        }
    }

    private static byte[] encode(Object value) {
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        if (value instanceof CharSequence || value instanceof Number) {
            try {
                // Unlike String.getBytes this refuses an unpaired surrogate
                // instead of storing a question mark in its place.
                ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value.toString()));
                return Arrays.copyOf(encoded.array(), encoded.limit());
            } catch (CharacterCodingException e) {
                throw new IllegalArgumentException("text is not valid Unicode", e);
            }
        }
        throw new IllegalArgumentException("expected String, byte[] or a number, got "
                + (value == null ? "null" : value.getClass().getName()));
    }

    private static List<byte[]> encodeAll(Object... args) {
        List<byte[]> encoded = new ArrayList<>(args.length);
        for (Object arg : args) {
            encoded.add(encode(arg));
        }
        return encoded;
    }

    private static String decode(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }

    // ==========================================
    // RESP2 CONNECTION
    // ==========================================

    /** One authenticated socket. Any exception makes it unusable. */
    private static final class Connection {
        private static final int MAX_LINE = 64 * 1024;
        private static final int MAX_BULK = 512 * 1024 * 1024;
        private static final long STALE_CHECK_NANOS = 1_000_000_000L;

        private final int timeoutMillis;
        private final Socket socket;
        private final InputStream in;
        private final OutputStream out;
        private long lastUsed = System.nanoTime();
        private boolean suspect;
        volatile boolean closed;

        Connection(String host, int port, String token, int timeoutMillis) {
            this.timeoutMillis = timeoutMillis;
            Socket opened = null;
            try {
                opened = dial(host, port, timeoutMillis);
                opened.setTcpNoDelay(true);
                opened.setSoTimeout(timeoutMillis);
                in = new BufferedInputStream(opened.getInputStream(), 64 * 1024);
                out = opened.getOutputStream();
            } catch (IOException e) {
                closeQuietly(opened);
                throw failure("cannot connect to " + host + ":" + port, e);
            }
            socket = opened;
            if (token != null) {
                try {
                    authenticate(token);
                } catch (RuntimeException e) {
                    close();
                    throw e;
                }
            }
        }

        /** Tries every address of the host, since "localhost" may be ::1 or 127.0.0.1. */
        private static Socket dial(String host, int port, int timeoutMillis) throws IOException {
            IOException last = null;
            for (InetAddress address : InetAddress.getAllByName(host)) {
                Socket candidate = new Socket();
                try {
                    candidate.connect(new InetSocketAddress(address, port), timeoutMillis);
                    return candidate;
                } catch (IOException e) {
                    closeQuietly(candidate);
                    last = e;
                }
            }
            throw last;
        }

        private static void closeQuietly(Socket socket) {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // Nothing useful can be done with a socket that fails to close.
                }
            }
        }

        private static SiderConnectionException failure(String what, IOException cause) {
            String reason = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
            return new SiderConnectionException(what + ": " + reason, cause);
        }

        void authenticate(String token) {
            Object reply = call(encodeAll("AUTH", token));
            if (reply instanceof SiderException) {
                throw new SiderAuthException(((SiderException) reply).getMessage());
            }
        }

        /**
         * Sends one command and returns its reply. A server error is returned, not
         * thrown, because the connection is still usable after it.
         */
        Object call(List<byte[]> args) {
            send(args);
            Object reply = readReply();
            lastUsed = System.nanoTime();
            // The server hangs up after some errors, such as an oversized request.
            suspect = reply instanceof SiderException;
            return reply;
        }

        void send(List<byte[]> args) {
            ByteArrayOutputStream request = new ByteArrayOutputStream();
            request.writeBytes(encode("*" + args.size() + "\r\n"));
            for (byte[] arg : args) {
                request.writeBytes(encode("$" + arg.length + "\r\n"));
                request.writeBytes(arg);
                request.write('\r');
                request.write('\n');
            }
            try {
                request.writeTo(out);
            } catch (IOException e) {
                throw failure("connection lost while sending", e);
            }
        }

        /**
         * True if the server has closed this idle connection, or has sent bytes
         * nobody asked for. Java can only learn that by a read, which costs a
         * millisecond, so a connection in steady successful use is not checked.
         */
        boolean isStale() {
            if (!suspect && System.nanoTime() - lastUsed < STALE_CHECK_NANOS) {
                return false;
            }
            try {
                return awaitData(1);
            } catch (IOException e) {
                return true;
            }
        }

        /** Waits for a reply to begin, without consuming any of it. */
        boolean awaitData(int millis) throws IOException {
            socket.setSoTimeout(millis);
            try {
                in.mark(1);
                if (in.read() < 0) {
                    throw new EOFException("server closed the connection");
                }
                in.reset();
                return true;
            } catch (SocketTimeoutException e) {
                return false;
            } finally {
                socket.setSoTimeout(timeoutMillis);
            }
        }

        Object readReply() {
            try {
                return parse();
            } catch (IOException e) {
                throw failure("connection lost while waiting for a reply", e);
            }
        }

        private Object parse() throws IOException {
            String line = readLine();
            char kind = line.isEmpty() ? 0 : line.charAt(0);
            String rest = line.isEmpty() ? "" : line.substring(1);
            switch (kind) {
                case '+':
                    return rest;
                case '-':
                    return rest.startsWith("NOAUTH") || rest.startsWith("WRONGPASS")
                            ? new SiderAuthException(rest) : new SiderException(rest);
                case ':':
                    return parseNumber(rest);
                case '$':
                    int length = parseLength(rest);
                    if (length < 0) {
                        return null;
                    }
                    byte[] data = in.readNBytes(length);
                    if (data.length < length) {
                        throw new EOFException("server closed the connection");
                    }
                    if (readByte() != '\r' || readByte() != '\n') {
                        throw new IOException("protocol error: value is not terminated");
                    }
                    return data;
                case '*':
                    int count = parseLength(rest);
                    if (count < 0) {
                        return null;
                    }
                    List<Object> items = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        items.add(parse());
                    }
                    return items;
                default:
                    throw new IOException("protocol error: unexpected reply "
                            + line.substring(0, Math.min(32, line.length())));
            }
        }

        private static long parseNumber(String text) throws IOException {
            try {
                return Long.parseLong(text);
            } catch (NumberFormatException e) {
                throw new IOException("protocol error: bad number " + text, e);
            }
        }

        private static int parseLength(String text) throws IOException {
            long length = parseNumber(text);
            if (length < -1 || length > MAX_BULK) {
                throw new IOException("protocol error: bad length " + length);
            }
            return (int) length;
        }

        private int readByte() throws IOException {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("server closed the connection");
            }
            return b;
        }

        private String readLine() throws IOException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            int b = readByte();
            while (true) {
                if (b == '\r') {
                    b = readByte();
                    if (b == '\n') {
                        return decode(line.toByteArray());
                    }
                    line.write('\r');
                } else {
                    line.write(b);
                    b = readByte();
                }
                if (line.size() > MAX_LINE) {
                    throw new IOException("protocol error: reply line too long");
                }
            }
        }

        void close() {
            closed = true;
            closeQuietly(socket);
        }
    }

    // ==========================================
    // SIDER CLIENT (DRIVER)
    // ==========================================

    /**
     * A client for one Sider server. Threads may share it: commands are serialised.
     *
     * <p>A broken connection is reopened by the next command. A command whose
     * reply was lost is repeated only if it is read-only. A write in that position
     * throws {@link SiderConnectionException}, because it may or may not have been
     * applied.
     */
    public static class SiderClient implements AutoCloseable {
        /** Commands that change nothing and may therefore be sent a second time. */
        private static final Set<String> READ_ONLY = Set.of("GET", "MGET", "TTL", "PTTL", "EXISTS", "STRLEN",
                "TYPE", "KEYS", "DBSIZE", "INFO", "PING", "ECHO");
        /** Commands that switch a connection out of request/response mode. */
        private static final Set<String> PUSH_MODE = Set.of("SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE",
                "PUNSUBSCRIBE", "MONITOR");
        private static final int POLL_MILLIS = 200;
        /**
         * An idle subscription is checked this often, so a server that vanished
         * without closing the connection is noticed. Package-private for the tests.
         */
        static volatile int heartbeatMillis = 15_000;

        private final String host;
        private final int port;
        private final int timeoutMillis;
        private String token;
        private volatile Connection connection;
        private final Set<Subscription> subscriptions = ConcurrentHashMap.newKeySet();

        private static final class Subscription {
            final byte[] channel;
            final Connection connection;

            Subscription(byte[] channel, Connection connection) {
                this.channel = channel;
                this.connection = connection;
            }
        }

        public SiderClient(String host, int port) {
            this(host, port, null);
        }

        public SiderClient(String host, int port, String token) {
            this(host, port, token, DEFAULT_TIMEOUT_MILLIS, true);
        }

        /**
         * @param timeoutMillis limit for connecting and for each wait for the server
         * @param autoConnect   false leaves connecting to the first command
         */
        public SiderClient(String host, int port, String token, int timeoutMillis, boolean autoConnect) {
            if (timeoutMillis <= 0) {
                throw new IllegalArgumentException("timeoutMillis must be positive");
            }
            this.host = host;
            this.port = port;
            this.token = token == null || token.isEmpty() ? null : token;
            this.timeoutMillis = timeoutMillis;
            if (autoConnect) {
                connect();
            }
        }

        /** Opens a new connection and authenticates. Returns true or throws. */
        public synchronized boolean connect() {
            drop();
            connection = open();
            return true;
        }

        public boolean isConnected() {
            return connection != null;
        }

        /** Authenticates, and uses this token for later connections. */
        public synchronized String auth(String newToken) {
            if (connection != null && connection.isStale()) {
                drop();
            }
            if (connection == null) {
                connection = new Connection(host, port, newToken, timeoutMillis);
            } else {
                try {
                    connection.authenticate(newToken);
                } catch (SiderConnectionException e) {
                    drop();
                    throw e;
                }
            }
            token = newToken;
            return "OK";
        }

        private Connection open() {
            return new Connection(host, port, token, timeoutMillis);
        }

        private void drop() {
            if (connection != null) {
                connection.close();
                connection = null;
            }
        }

        /**
         * Sends any request/response command, e.g.
         * {@code execute("SET", key, value, "NX")}. Arguments are String, byte[] or
         * numbers. Returns the RESP reply as is: String for a status, byte[] for a
         * value, Long, List, or null.
         */
        public Object execute(Object... args) {
            if (args.length == 0) {
                throw new IllegalArgumentException("no command given");
            }
            List<byte[]> encoded = encodeAll(args);
            String name = decode(encoded.get(0)).toUpperCase(Locale.ROOT);
            if (PUSH_MODE.contains(name)) {
                throw new IllegalArgumentException("use subscribe() and unsubscribe() for channels");
            }
            Object reply = call(encoded, READ_ONLY.contains(name));
            if (reply instanceof SiderException) {
                throw (SiderException) reply;
            }
            return reply;
        }

        private synchronized Object call(List<byte[]> encoded, boolean repeatable) {
            if (connection != null && connection.isStale()) {
                drop();
            }
            boolean reused = connection != null;
            if (!reused) {
                connection = open();
            }
            try {
                return callOnce(encoded);
            } catch (SiderConnectionException e) {
                if (!repeatable) {
                    throw new SiderConnectionException(
                            e.getMessage() + "; the command may or may not have been applied", e.getCause());
                }
                if (e.isTimeout() || !reused) {
                    throw e;
                }
            }
            connection = open();
            return callOnce(encoded);
        }

        private Object callOnce(List<byte[]> encoded) {
            boolean answered = false;
            try {
                Object reply = connection.call(encoded);
                answered = true;
                return reply;
            } finally {
                // An unread reply would be taken for the answer to the next command.
                if (!answered) {
                    drop();
                }
            }
        }

        private String text(Object... args) {
            Object reply = execute(args);
            return reply instanceof byte[] ? decode((byte[]) reply) : String.valueOf(reply);
        }

        private static long positive(long ttlSeconds) {
            if (ttlSeconds <= 0) {
                throw new IllegalArgumentException("ttl must be a positive number of seconds");
            }
            return ttlSeconds;
        }

        /** Stores a value without expiry. Returns "OK". */
        public String put(String key, String value) {
            return text("SET", key, value);
        }

        public String put(String key, byte[] value) {
            return text("SET", key, value);
        }

        /** Stores a value that expires after ttlSeconds. Returns "OK". */
        public String putWithTtl(String key, long ttlSeconds, String value) {
            return text("SET", key, value, "EX", positive(ttlSeconds));
        }

        public String putWithTtl(String key, long ttlSeconds, byte[] value) {
            return text("SET", key, value, "EX", positive(ttlSeconds));
        }

        /** Returns the value, or null if the key does not exist. */
        public String get(String key) {
            byte[] value = getBytes(key);
            if (value == null) {
                return null;
            }
            try {
                return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
            } catch (CharacterCodingException e) {
                throw new SiderException("value is not UTF-8 text; read it with getBytes()", e);
            }
        }

        /** Returns the value, or null if the key does not exist. */
        public byte[] getBytes(String key) {
            return (byte[]) execute("GET", key);
        }

        /** Deletes a key. Returns "OK" whether or not it existed. */
        public String delete(String key) {
            execute("DEL", key);
            return "OK";
        }

        /** Sets a new expiry. Returns "1", or "0" if the key does not exist. */
        public String expire(String key, long ttlSeconds) {
            return text("EXPIRE", key, positive(ttlSeconds));
        }

        /** Returns the seconds left: "-1" without expiry, "-2" if missing. */
        public String ttl(String key) {
            return text("TTL", key);
        }

        /** Deletes every key starting with the prefix. Returns "CLEARED count". */
        public String clear(String keyPrefix) {
            return "CLEARED " + text("CLEAR", keyPrefix);
        }

        /** Publishes a message. Returns "PUBLISHED subscribers-reached". */
        public String publish(String channel, String message) {
            return "PUBLISHED " + text("PUBLISH", channel, message);
        }

        public String publish(String channel, byte[] message) {
            return "PUBLISHED " + text("PUBLISH", channel, message);
        }

        public String compact() {
            return text("COMPACT");
        }

        public String ping() {
            return text("PING");
        }

        public String info() {
            return text("INFO");
        }

        /**
         * Delivers messages to the consumer, on the calling thread, until running
         * returns false, or unsubscribe or close is called.
         *
         * <p>It uses its own connection, so this client stays usable meanwhile.
         * running is first asked once the server has confirmed the subscription, and
         * then several times a second. If the connection is lost this throws
         * SiderConnectionException: messages published until you subscribe again are
         * gone, so that is not hidden by reconnecting silently.
         *
         * <p>Bytes that are not UTF-8 are replaced; see {@link #subscribeBytes}.
         */
        public void subscribe(String channel, Consumer<String> consumer, BooleanSupplier running) {
            subscribeBytes(channel, message -> consumer.accept(decode(message)), running);
        }

        /** Like {@link #subscribe}, for messages that are not text. */
        public void subscribeBytes(String channel, Consumer<byte[]> consumer, BooleanSupplier running) {
            Connection conn;
            synchronized (this) {
                conn = open();
            }
            Subscription subscription = new Subscription(encode(channel), conn);
            subscriptions.add(subscription);
            try {
                Object reply = conn.call(encodeAll("SUBSCRIBE", channel));
                if (reply instanceof SiderException) {
                    throw (SiderException) reply;
                }
                deliver(conn, consumer, running);
            } catch (SiderConnectionException e) {
                if (!conn.closed) {
                    throw e;
                }
            } finally {
                conn.close();
                subscriptions.remove(subscription);
            }
        }

        private void deliver(Connection conn, Consumer<byte[]> consumer, BooleanSupplier running) {
            long quietSince = System.nanoTime();
            boolean pinged = false;
            while (!conn.closed && running.getAsBoolean()) {
                boolean arrived;
                try {
                    arrived = conn.awaitData(POLL_MILLIS);
                } catch (IOException e) {
                    throw Connection.failure("subscription lost", e);
                }
                if (!arrived) {
                    long quietMillis = (System.nanoTime() - quietSince) / 1_000_000;
                    if (!pinged && quietMillis >= heartbeatMillis) {
                        conn.send(encodeAll("PING"));
                        pinged = true;
                        quietSince = System.nanoTime();
                    } else if (pinged && quietMillis >= timeoutMillis) {
                        throw Connection.failure("subscription lost",
                                new SocketTimeoutException("server stopped responding"));
                    }
                    continue;
                }
                Object reply = conn.readReply();
                if (reply instanceof SiderException) {
                    throw (SiderException) reply;
                }
                if (reply instanceof List) {
                    List<?> push = (List<?>) reply;
                    if (push.size() == 3 && push.get(0) instanceof byte[] && push.get(2) instanceof byte[]
                            && "message".equals(decode((byte[]) push.get(0)))) {
                        consumer.accept((byte[]) push.get(2));
                    }
                }
                pinged = false;
                quietSince = System.nanoTime();
            }
        }

        /** Ends this client's subscriptions to a channel; their subscribe calls return. */
        public String unsubscribe(String channel) {
            byte[] wanted = encode(channel);
            for (Subscription subscription : subscriptions) {
                if (Arrays.equals(subscription.channel, wanted)) {
                    subscription.connection.close();
                }
            }
            return "UNSUBSCRIBED " + channel;
        }

        /**
         * Runs one command written the way the interactive client accepts it, such as
         * {@code PUT key some value}. The last argument is the rest of the text and may
         * contain spaces and newlines. Do not build commands from untrusted text this
         * way, since a space in a key would shift the arguments: call the methods above.
         */
        public String sendRaw(String rawCmd) {
            String trimmed = rawCmd.trim();
            String name = trimmed.split("\\s+", 2)[0].toUpperCase(Locale.ROOT);
            switch (name) {
                case "AUTH":
                    return auth(arguments(trimmed, 1)[1]);
                case "PING":
                    return ping();
                case "INFO":
                    return info();
                case "COMPACT":
                    return compact();
                case "GET":
                    byte[] value = getBytes(arguments(trimmed, 1)[1]);
                    return value == null ? "(nil)" : decode(value);
                case "DEL":
                    return delete(arguments(trimmed, 1)[1]);
                case "TTL":
                    return ttl(arguments(trimmed, 1)[1]);
                case "CLEAR":
                    return clear(arguments(trimmed, 1)[1]);
                case "UNSUBSCRIBE":
                    return unsubscribe(arguments(trimmed, 1)[1]);
                case "PUT": {
                    String[] parts = arguments(trimmed, 2);
                    return put(parts[1], parts[2]);
                }
                case "EXPIRE": {
                    String[] parts = arguments(trimmed, 2);
                    return expire(parts[1], seconds(parts[2]));
                }
                case "PUBLISH": {
                    String[] parts = arguments(trimmed, 2);
                    return publish(parts[1], parts[2]);
                }
                case "PUTEX": {
                    String[] parts = arguments(trimmed, 3);
                    return putWithTtl(parts[1], seconds(parts[2]), parts[3]);
                }
                default:
                    throw new IllegalArgumentException("unknown command: " + name);
            }
        }

        private static String[] arguments(String line, int count) {
            String[] parts = line.split("\\s+", count + 1);
            if (parts.length != count + 1) {
                throw new IllegalArgumentException(parts[0] + " takes " + count + " argument(s)");
            }
            return parts;
        }

        private static long seconds(String text) {
            try {
                return positive(Long.parseLong(text));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("ttl must be a positive number of seconds", e);
            }
        }

        /** Closes the connection and ends every subscription made from this client. */
        @Override
        public void close() {
            for (Subscription subscription : subscriptions) {
                subscription.connection.close();
            }
            synchronized (this) {
                drop();
            }
        }
    }

    // ==========================================
    // INTERACTIVE CLI (MAIN)
    // ==========================================

    private static final String HELP = String.join(System.lineSeparator(),
            "  AUTH <token>             Authenticate",
            "  PING                     Health check",
            "  INFO                     Server statistics",
            "  PUT <key> <value>        Store a value",
            "  PUTEX <key> <ttl> <val>  Store a value that expires after ttl seconds",
            "  GET <key>                Read a value",
            "  DEL <key>                Delete a key",
            "  EXPIRE <key> <ttl>       Set the expiry in seconds",
            "  TTL <key>                Read the remaining seconds",
            "  CLEAR <prefix>           Delete keys by prefix",
            "  SUBSCRIBE <channel>      Print messages until Enter is pressed",
            "  PUBLISH <channel> <msg>  Publish a message",
            "  COMPACT                  Trigger compaction",
            "  CONNECT <host> [port] [token]",
            "  EXIT");

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static SiderClient dial(String host, int port, String token, PrintStream out) {
        SiderClient client = new SiderClient(host, port, token, DEFAULT_TIMEOUT_MILLIS, false);
        try {
            client.connect();
            out.println("Connected to " + host + ":" + port);
        } catch (SiderException e) {
            out.println("Error: " + e.getMessage());
        }
        return client;
    }

    private static void printMessages(SiderClient client, String channel, BufferedReader in, PrintStream out)
            throws IOException, InterruptedException {
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean announced = new AtomicBoolean();
        Thread subscriber = new Thread(() -> {
            try {
                client.subscribe(channel, message -> out.println("MESSAGE " + channel + " " + message), () -> {
                    if (announced.compareAndSet(false, true)) {
                        out.println("SUBSCRIBED " + channel + " (press Enter to stop)");
                    }
                    return running.get();
                });
            } catch (SiderException e) {
                out.println("Error: " + e.getMessage() + " (press Enter to continue)");
            }
        });
        subscriber.start();
        in.readLine();
        running.set(false);
        subscriber.join();
        out.println("UNSUBSCRIBED " + channel);
    }

    /** Usage: java SiderCLI [host] [port] [token]; defaults come from SIDER_HOST, SIDER_PORT and SIDER_TOKEN. */
    public static void main(String[] args) throws IOException, InterruptedException {
        PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

        String host = args.length > 0 ? args[0] : env("SIDER_HOST", DEFAULT_HOST);
        String portText = args.length > 1 ? args[1] : env("SIDER_PORT", String.valueOf(DEFAULT_PORT));
        String token = args.length > 2 ? args[2] : env("SIDER_TOKEN", null);
        int port;
        try {
            port = Integer.parseInt(portText);
        } catch (NumberFormatException e) {
            System.err.println("Usage: java SiderCLI [host] [port] [token]; not a port: " + portText);
            System.exit(2);
            return;
        }

        SiderClient client = dial(host, port, token, out);
        out.println("Type HELP for commands, EXIT to quit.");
        try {
            while (true) {
                out.print(host + ":" + port + "> ");
                out.flush();
                String line = in.readLine();
                if (line == null) {
                    out.println();
                    return;
                }
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                String[] parts = line.split("\\s+");
                try {
                    switch (parts[0].toUpperCase(Locale.ROOT)) {
                        case "EXIT":
                        case "QUIT":
                            return;
                        case "HELP":
                            out.println(HELP);
                            break;
                        case "CONNECT":
                            if (parts.length < 2 || parts.length > 4) {
                                out.println("Usage: CONNECT <host> [port] [token]");
                                break;
                            }
                            int newPort = parts.length > 2 ? Integer.parseInt(parts[2]) : DEFAULT_PORT;
                            client.close();
                            host = parts[1];
                            port = newPort;
                            client = dial(host, port, parts.length > 3 ? parts[3] : null, out);
                            break;
                        case "SUBSCRIBE":
                            printMessages(client, SiderClient.arguments(line, 1)[1], in, out);
                            break;
                        default:
                            out.println(client.sendRaw(line));
                    }
                } catch (SiderException | IllegalArgumentException e) {
                    out.println("Error: " + e.getMessage());
                }
            }
        } finally {
            client.close();
        }
    }
}
