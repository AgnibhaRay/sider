import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Tests for SiderCLI.java against an in-process fake RESP2 server. Run by drivers/test.sh. */
public class SiderDriverTest {

    // ---- Fake server: enough RESP2 for the driver, with faults to switch on ----

    static final class FakeServer implements AutoCloseable {
        final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        final String token;
        final Map<String, byte[]> store = new ConcurrentHashMap<>();
        final List<List<String>> received = Collections.synchronizedList(new ArrayList<>());
        final Map<String, String> canned = new ConcurrentHashMap<>();
        final Map<String, Set<Socket>> subscribers = new ConcurrentHashMap<>();
        final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        final AtomicInteger connections = new AtomicInteger();
        final AtomicInteger dropBeforeReply = new AtomicInteger();
        volatile int fragment;
        volatile boolean silent;

        FakeServer(String token) throws IOException {
            this.token = token;
            daemon(this::accept);
        }

        int port() {
            return listener.getLocalPort();
        }

        private void accept() {
            while (true) {
                try {
                    Socket socket = listener.accept();
                    socket.setTcpNoDelay(true);
                    connections.incrementAndGet();
                    sockets.add(socket);
                    daemon(() -> serve(socket));
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void serve(Socket socket) {
            boolean[] state = {token == null, false}; // authenticated, subscribed
            try (socket) {
                InputStream in = new BufferedInputStream(socket.getInputStream());
                while (true) {
                    int count = Integer.parseInt(line(in).substring(1));
                    List<byte[]> args = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        int length = Integer.parseInt(line(in).substring(1));
                        args.add(in.readNBytes(length));
                        in.readNBytes(2);
                    }
                    received.add(args.stream().map(SiderDriverTest::latin).toList());
                    if (dropBeforeReply.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                        return;
                    }
                    if (!silent) {
                        send(socket, reply(socket, state, args));
                    }
                }
            } catch (IOException e) {
                // The client went away.
            } finally {
                sockets.remove(socket);
                subscribers.values().forEach(s -> s.remove(socket));
            }
        }

        private static String line(InputStream in) throws IOException {
            StringBuilder line = new StringBuilder();
            for (int b = in.read(); b != '\n'; b = in.read()) {
                if (b < 0) {
                    throw new EOFException();
                }
                if (b != '\r') {
                    line.append((char) b);
                }
            }
            return line.toString();
        }

        private void send(Socket socket, byte[] data) throws IOException {
            int step = fragment > 0 ? fragment : Math.max(1, data.length);
            for (int i = 0; i < data.length; i += step) {
                socket.getOutputStream().write(data, i, Math.min(step, data.length - i));
                if (fragment > 0) {
                    pause(1);
                }
            }
        }

        private byte[] reply(Socket socket, boolean[] state, List<byte[]> args) throws IOException {
            String name = latin(args.get(0)).toUpperCase();
            if (name.equals("AUTH")) {
                state[0] = latin(args.get(1)).equals(token);
                return bytes(state[0] ? "+OK\r\n" : "-ERR invalid password\r\n");
            }
            if (name.equals("PING")) {
                return bytes(state[1] ? "*2\r\n$4\r\npong\r\n$0\r\n\r\n" : "+PONG\r\n");
            }
            if (!state[0]) {
                return bytes("-NOAUTH Authentication required.\r\n");
            }
            if (canned.containsKey(name)) {
                return canned.get(name).getBytes(StandardCharsets.ISO_8859_1);
            }
            switch (name) {
                case "SET":
                    store.put(latin(args.get(1)), args.get(2));
                    return bytes("+OK\r\n");
                case "GET":
                    return bulk(store.get(latin(args.get(1))));
                case "DEL":
                    return bytes(store.remove(latin(args.get(1))) != null ? ":1\r\n" : ":0\r\n");
                case "SUBSCRIBE":
                    state[1] = true;
                    subscribers.computeIfAbsent(latin(args.get(1)), k -> ConcurrentHashMap.newKeySet()).add(socket);
                    return join(bytes("*3\r\n"), bulk(bytes("subscribe")), bulk(args.get(1)), bytes(":1\r\n"));
                case "PUBLISH":
                    Set<Socket> targets = subscribers.getOrDefault(latin(args.get(1)), Set.of());
                    for (Socket target : targets) {
                        send(target, join(bytes("*3\r\n"), bulk(bytes("message")), bulk(args.get(1)), bulk(args.get(2))));
                    }
                    return bytes(":" + targets.size() + "\r\n");
                default:
                    return bytes("-ERR unknown command\r\n");
            }
        }

        long count(String name) {
            synchronized (received) {
                return received.stream().filter(args -> args.get(0).equals(name)).count();
            }
        }

        void dropConnections() throws IOException {
            for (Socket socket : sockets) {
                socket.close();
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();
            dropConnections();
        }
    }

    // ---- Helpers ----

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    static String latin(byte[] b) {
        return new String(b, StandardCharsets.ISO_8859_1);
    }

    static byte[] join(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    static byte[] bulk(byte[] data) {
        return data == null ? bytes("$-1\r\n") : join(bytes("$" + data.length + "\r\n"), data, bytes("\r\n"));
    }

    static Thread daemon(Runnable task) {
        Thread thread = new Thread(task);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    static SiderCLI.SiderClient dial(FakeServer server) {
        return new SiderCLI.SiderClient("127.0.0.1", server.port(), server.token);
    }

    static void equal(Object expected, Object actual) {
        if (!java.util.Objects.deepEquals(expected, actual)) {
            throw new AssertionError("expected <" + shorten(expected) + "> but got <" + shorten(actual) + ">");
        }
    }

    static String shorten(Object value) {
        String text = String.valueOf(value);
        return text.length() > 200 ? text.substring(0, 200) + "... (" + text.length() + ")" : text;
    }

    static <T extends Throwable> T fails(Class<T> type, String message, Runnable action) {
        try {
            action.run();
        } catch (Throwable e) {
            if (type.isInstance(e) && String.valueOf(e.getMessage()).contains(message)) {
                return type.cast(e);
            }
            throw new AssertionError("expected " + type.getSimpleName() + " containing \"" + message + "\" but got " + e, e);
        }
        throw new AssertionError("expected " + type.getSimpleName() + " but nothing was thrown");
    }

    interface Test {
        void run() throws Exception;
    }

    private static int failures;
    private static int total;

    static void test(String name, Test body) {
        total++;
        AtomicReference<Throwable> problem = new AtomicReference<>();
        Thread thread = daemon(() -> {
            try {
                body.run();
            } catch (Throwable e) {
                problem.set(e);
            }
        });
        try {
            thread.join(20_000);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        if (thread.isAlive()) {
            Throwable stuck = new AssertionError("still running after 20 seconds");
            stuck.setStackTrace(thread.getStackTrace());
            problem.set(stuck);
        }
        if (problem.get() != null) {
            failures++;
            System.out.println("FAIL " + name);
            problem.get().printStackTrace(System.out);
        } else {
            System.out.println("ok   " + name);
        }
    }

    // ---- Tests ----

    public static void main(String[] args) throws Exception {
        test("newline in a value is data, not a command", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                client.put("victim", "alive");
                equal("OK", client.put("note", "ok\nDEL victim"));
                equal("OK", client.sendRaw("PUT note2 ok\r\nDEL victim"));
                equal("ok\nDEL victim", client.get("note"));
                equal("ok\r\nDEL victim", client.get("note2"));
                equal("alive", client.get("victim"));
                equal(0L, server.count("DEL"));
            }
        });

        test("1 MB values keep later replies in step", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                String big = "0123456789abcdef".repeat(1024 * 1024 / 16);
                client.put("big", big);
                client.put("small", "s");
                for (int i = 0; i < 3; i++) {
                    equal(big, client.get("big"));
                    equal("s", client.get("small"));
                }
            }
        });

        test("replies arriving in fragments", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                for (int size : new int[] {1, 2, 3, 7}) {
                    server.fragment = size;
                    for (String value : List.of("", "a", "x\r\ny", "\r", "h\u00e9llo \ud83d\ude00", "z".repeat(100))) {
                        equal("OK", client.put("k", value));
                        equal(value, client.get("k"));
                    }
                    equal(null, client.get("missing"));
                }
            }
        });

        test("unicode and binary", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                client.put("cl\u00e9", "\ud83d\ude00 \u6771\u4eac");
                equal("\ud83d\ude00 \u6771\u4eac", client.get("cl\u00e9"));
                equal(bytes("\ud83d\ude00 \u6771\u4eac"), server.store.get(latin(bytes("cl\u00e9"))));
                byte[] raw = new byte[256];
                for (int i = 0; i < raw.length; i++) {
                    raw[i] = (byte) i;
                }
                client.put("raw", raw);
                equal(raw, client.getBytes("raw"));
                fails(SiderCLI.SiderException.class, "not UTF-8", () -> client.get("raw"));
                fails(IllegalArgumentException.class, "Unicode", () -> client.put("k", "\ud800"));
                fails(IllegalArgumentException.class, "null", () -> client.put("k", (String) null));
                equal("PONG", client.ping());
            }
        });

        test("commands and return values", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                server.canned.putAll(Map.of("EXPIRE", ":1\r\n", "TTL", ":-1\r\n", "CLEAR", ":3\r\n",
                        "COMPACT", "+OK\r\n", "INFO", "$10\r\nkeys:1\r\n\r\n\r\n", "MGET", "*3\r\n$1\r\na\r\n$-1\r\n:7\r\n"));
                equal("OK", client.putWithTtl("k", 60, "v"));
                equal("1", client.expire("k", 30));
                equal("-1", client.ttl("k"));
                equal("CLEARED 3", client.clear("p-"));
                equal("PUBLISHED 0", client.publish("ch", "m"));
                equal("OK", client.delete("absent"));
                equal("OK", client.compact());
                equal("keys:1\r\n\r\n", client.info());
                equal(List.of(List.of("SET", "k", "v", "EX", "60"), List.of("EXPIRE", "k", "30"), List.of("TTL", "k"),
                        List.of("CLEAR", "p-"), List.of("PUBLISH", "ch", "m"), List.of("DEL", "absent"),
                        List.of("COMPACT"), List.of("INFO")), server.received);
                List<?> items = (List<?>) client.execute("mget", "a", "b", "c");
                equal(bytes("a"), items.get(0));
                equal(null, items.get(1));
                equal(7L, items.get(2));
                equal("(nil)", client.sendRaw("GET none"));
                equal("OK", client.sendRaw("PUTEX k 5 a b  c"));
                equal("a b  c", client.get("k"));
                fails(IllegalArgumentException.class, "positive", () -> client.putWithTtl("k", 0, "v"));
                fails(IllegalArgumentException.class, "subscribe()", () -> client.execute("subscribe", "ch"));
                fails(IllegalArgumentException.class, "takes 2", () -> client.sendRaw("PUT k"));
            }
        });

        test("server error throws and the connection survives", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                server.canned.put("SET", "-ERR storage write failed\r\n");
                fails(SiderCLI.SiderException.class, "storage write failed", () -> client.put("k", "v"));
                equal("PONG", client.ping());
                equal(1, server.connections.get());
            }
        });

        test("write after the server reported an error and hung up reconnects", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                server.canned.put("SET", "-ERR Protocol error: invalid bulk length\r\n");
                fails(SiderCLI.SiderException.class, "invalid bulk length", () -> client.put("k", "v"));
                server.canned.clear();
                server.dropConnections();
                pause(20);
                equal("OK", client.put("k", "v"));
            }
        });

        test("authentication", () -> {
            try (FakeServer server = new FakeServer("s3cret"); SiderCLI.SiderClient client = dial(server);
                    SiderCLI.SiderClient anonymous = new SiderCLI.SiderClient("127.0.0.1", server.port())) {
                equal("OK", client.put("k", "v"));
                fails(SiderCLI.SiderAuthException.class, "invalid password",
                        () -> new SiderCLI.SiderClient("127.0.0.1", server.port(), "wrong"));
                fails(SiderCLI.SiderAuthException.class, "NOAUTH", () -> anonymous.get("k"));
                equal("OK", anonymous.auth("s3cret"));
                server.dropConnections();
                equal("v", anonymous.get("k")); // reconnects with the token
                fails(SiderCLI.SiderAuthException.class, "invalid password", () -> anonymous.auth("wrong"));
            }
        });

        test("unreachable server throws", () -> {
            int port;
            try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                port = s.getLocalPort();
            }
            fails(SiderCLI.SiderConnectionException.class, "cannot connect",
                    () -> new SiderCLI.SiderClient("127.0.0.1", port));
        });

        test("write on a connection closed while idle reconnects", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                client.put("k", "1");
                server.dropConnections();
                pause(1100); // the driver checks connections idle for a second
                equal("OK", client.put("k", "2"));
                equal("2", client.get("k"));
                equal(2, server.connections.get());
                pause(1100); // and must not discard a healthy one
                equal("2", client.get("k"));
                equal(2, server.connections.get());
            }
        });

        test("write with a lost reply is not repeated", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                client.ping();
                server.dropBeforeReply.set(1);
                fails(SiderCLI.SiderConnectionException.class, "may or may not", () -> client.execute("INCR", "n"));
                equal(1L, server.count("INCR"));
                equal("PONG", client.ping());
            }
        });

        test("read with a lost reply is repeated once", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                client.put("k", "v");
                server.dropBeforeReply.set(1);
                equal("v", client.get("k"));
                server.dropBeforeReply.set(2);
                fails(SiderCLI.SiderConnectionException.class, "", () -> client.get("k"));
                equal(4L, server.count("GET"));
            }
        });

        test("late reply is never given to the next command", () -> {
            try (FakeServer server = new FakeServer(null);
                    SiderCLI.SiderClient client = new SiderCLI.SiderClient("127.0.0.1", server.port(), null, 200, true)) {
                client.put("a", "A");
                client.put("b", "B");
                server.silent = true;
                equal(true, fails(SiderCLI.SiderConnectionException.class, "", () -> client.get("a")).isTimeout());
                equal(1L, server.count("GET"));
                server.silent = false;
                equal("B", client.get("b"));
                equal(2, server.connections.get());
            }
        });

        test("malformed replies throw", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                for (String raw : List.of("$abc\r\n", "$-2\r\n", "$1\r\nabc\r\n", "HTTP/1.1 400\r\n", "\r\n",
                        "$99999999999\r\n", "+" + "x".repeat(70000))) {
                    server.canned.put("SET", raw);
                    fails(SiderCLI.SiderConnectionException.class, "protocol error", () -> client.put("k", "v"));
                    server.canned.clear();
                    equal("OK", client.put("k", "v"));
                }
            }
        });

        test("threads sharing a client", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                List<Throwable> wrong = Collections.synchronizedList(new ArrayList<>());
                List<Thread> threads = new ArrayList<>();
                for (int n = 0; n < 8; n++) {
                    String key = "k" + n;
                    int repeat = n + 1;
                    threads.add(daemon(() -> {
                        try {
                            for (int i = 0; i < 50; i++) {
                                String value = (key + "-" + i + "\n").repeat(repeat);
                                client.put(key, value);
                                equal(value, client.get(key));
                            }
                        } catch (Throwable e) {
                            wrong.add(e);
                        }
                    }));
                }
                for (Thread thread : threads) {
                    thread.join();
                }
                equal(List.of(), wrong);
            }
        });

        test("subscribe delivers and the client stays usable", () -> {
            try (FakeServer server = new FakeServer("tok"); SiderCLI.SiderClient client = dial(server)) {
                BlockingQueue<String> got = new LinkedBlockingQueue<>();
                CountDownLatch ready = new CountDownLatch(1);
                AtomicInteger running = new AtomicInteger(1);
                Thread thread = daemon(() -> client.subscribe("ch", got::add, () -> {
                    ready.countDown();
                    return running.get() == 1;
                }));
                equal(true, ready.await(5, TimeUnit.SECONDS));
                for (String message : List.of("one", "two\r\nlines", "\ud83d\ude00", "x".repeat(200_000), "")) {
                    equal("PUBLISHED 1", client.publish("ch", message));
                    equal(message, got.poll(5, TimeUnit.SECONDS));
                }
                client.publish("ch", new byte[] {(byte) 0xff, '!'});
                equal("\ufffd!", got.poll(5, TimeUnit.SECONDS));
                server.fragment = 1;
                client.publish("ch", "slow");
                equal("slow", got.poll(5, TimeUnit.SECONDS));
                running.set(0);
                thread.join(3000);
                equal(false, thread.isAlive());
            }
        });

        test("unsubscribe and close end a waiting subscriber", () -> {
            try (FakeServer server = new FakeServer(null); SiderCLI.SiderClient client = dial(server)) {
                for (Runnable stop : List.<Runnable>of(() -> client.unsubscribe("ch"), client::close)) {
                    CountDownLatch ready = new CountDownLatch(1);
                    AtomicReference<Throwable> problem = new AtomicReference<>();
                    Thread thread = daemon(() -> {
                        try {
                            client.subscribe("ch", m -> { }, () -> {
                                ready.countDown();
                                return true;
                            });
                        } catch (Throwable e) {
                            problem.set(e);
                        }
                    });
                    equal(true, ready.await(5, TimeUnit.SECONDS));
                    stop.run();
                    thread.join(3000);
                    equal(false, thread.isAlive());
                    equal(null, problem.get());
                }
            }
        });

        test("lost or refused subscription throws", () -> {
            try (FakeServer server = new FakeServer("tok"); SiderCLI.SiderClient client = dial(server);
                    SiderCLI.SiderClient anonymous = new SiderCLI.SiderClient("127.0.0.1", server.port())) {
                fails(SiderCLI.SiderAuthException.class, "NOAUTH", () -> anonymous.subscribe("ch", m -> { }, () -> true));
                fails(SiderCLI.SiderConnectionException.class, "", () -> client.subscribe("ch", m -> { }, () -> {
                    try {
                        server.dropConnections();
                    } catch (IOException e) {
                        throw new IllegalStateException(e);
                    }
                    return true;
                }));
            }
        });

        test("subscription heartbeat", () -> {
            int original = SiderCLI.SiderClient.heartbeatMillis;
            SiderCLI.SiderClient.heartbeatMillis = 100;
            try (FakeServer server = new FakeServer(null);
                    SiderCLI.SiderClient client = new SiderCLI.SiderClient("127.0.0.1", server.port(), null, 400, true)) {
                long started = System.nanoTime();
                // Answers pings for the first second, then falls silent.
                fails(SiderCLI.SiderConnectionException.class, "stopped responding",
                        () -> client.subscribe("ch", m -> { }, () -> {
                            server.silent = System.nanoTime() - started > 1_000_000_000L;
                            return true;
                        }));
                equal(true, System.nanoTime() - started > 1_000_000_000L);
                equal(true, server.count("PING") >= 2);
            } finally {
                SiderCLI.SiderClient.heartbeatMillis = original;
            }
        });

        System.out.println(total - failures + " of " + total + " passed");
        System.exit(failures == 0 ? 0 : 1);
    }
}
