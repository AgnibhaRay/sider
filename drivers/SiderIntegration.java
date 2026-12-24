import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Exercises SiderCLI.java against a real Sider server. Run by drivers/integration.sh.
 * Reads SIDER_HOST, SIDER_PORT and SIDER_TOKEN. Touches only keys and channels under
 * a random prefix and removes them afterwards.
 */
public class SiderIntegration extends SiderDriverTest {

    public static void main(String[] args) throws Exception {
        String host = System.getenv("SIDER_HOST");
        int port = Integer.parseInt(System.getenv("SIDER_PORT"));
        String token = System.getenv("SIDER_TOKEN");
        String prefix = "driver-it:java:" + UUID.randomUUID() + ":";
        String key = prefix + "k";

        try (SiderCLI.SiderClient client = new SiderCLI.SiderClient(host, port, token, 30_000, true)) {
            try {
                check(client, host, port, token, prefix, key);
            } finally {
                client.clear(prefix);
            }
        }
        System.out.println("Java integration OK");
    }

    private static void check(SiderCLI.SiderClient client, String host, int port, String token, String prefix,
            String key) throws Exception {
        equal("PONG", client.ping());
        equal(null, client.get(prefix + "missing"));
        client.put(prefix + "victim", "alive");
        for (String value : List.of("plain", "", "ok\nDEL " + prefix + "victim", "a\r\nb", "h\u00e9 \ud83d\ude00",
                "x".repeat(1 << 20))) {
            equal("OK", client.put(key, value));
            equal(value, client.get(key));
        }
        equal("alive", client.get(prefix + "victim"));
        byte[] raw = new byte[1 << 20];
        for (int i = 0; i < raw.length; i++) {
            raw[i] = (byte) i;
        }
        client.put(prefix + "raw", raw);
        equal(raw, client.getBytes(prefix + "raw"));
        equal("OK", client.delete(prefix + "victim"));
        equal(null, client.get(prefix + "victim"));

        equal("OK", client.putWithTtl(key, 100, "v"));
        long left = Long.parseLong(client.ttl(key));
        equal(true, left >= 95 && left <= 100);
        equal("1", client.expire(key, 500));
        left = Long.parseLong(client.ttl(key));
        equal(true, left >= 495 && left <= 500);
        equal("-2", client.ttl(prefix + "none"));
        equal("0", client.expire(prefix + "none", 5));

        client.put(prefix + "clear:1", "1");
        client.put(prefix + "clear:2", "2");
        equal("CLEARED 2", client.clear(prefix + "clear:"));
        equal(true, client.compact().startsWith("OK"));
        equal(true, client.info().contains(":"));

        fails(SiderCLI.SiderException.class, "unknown command", () -> client.execute("NOSUCHCOMMAND"));
        SiderCLI.SiderException refused = fails(SiderCLI.SiderException.class, "",
                () -> client.put(prefix + "huge", new byte[40 << 20]));
        equal(SiderCLI.SiderException.class, refused.getClass());
        equal("OK", client.put(key, "v"));

        if (token != null && !token.isEmpty()) {
            fails(SiderCLI.SiderAuthException.class, "", () -> new SiderCLI.SiderClient(host, port, "wrong-" + token));
            try (SiderCLI.SiderClient anonymous = new SiderCLI.SiderClient(host, port)) {
                fails(SiderCLI.SiderAuthException.class, "", () -> anonymous.get(key));
            }
        }

        SiderCLI.SiderClient.heartbeatMillis = 100;
        String channel = prefix + "ch";
        BlockingQueue<String> got = new LinkedBlockingQueue<>();
        CountDownLatch ready = new CountDownLatch(1);
        AtomicBoolean running = new AtomicBoolean(true);
        Thread thread = daemon(() -> client.subscribe(channel, got::add, () -> {
            ready.countDown();
            return running.get();
        }));
        equal(true, ready.await(5, TimeUnit.SECONDS));
        for (String message : List.of("one", "two\r\nlines", "\ud83d\ude00", "x".repeat(100_000))) {
            equal("PUBLISHED 1", client.publish(channel, message));
            equal(message, got.poll(5, TimeUnit.SECONDS));
        }
        pause(1000); // long enough for heartbeats to be sent and answered
        equal("PUBLISHED 1", client.publish(channel, "late"));
        equal("late", got.poll(5, TimeUnit.SECONDS));
        running.set(false);
        thread.join(5000);
        equal(false, thread.isAlive());
    }
}
