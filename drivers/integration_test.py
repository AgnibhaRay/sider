"""Exercises py-driver.py against a real Sider server. Run by drivers/integration.sh.

Reads SIDER_HOST, SIDER_PORT and SIDER_TOKEN. Touches only keys and channels under
a random prefix and removes them afterwards.
"""

import os
import threading
import unittest
import uuid

from test_python_driver import sider

PREFIX = f"driver-it:py:{uuid.uuid4().hex}:"
ADDRESS = (os.environ["SIDER_HOST"], int(os.environ["SIDER_PORT"]))
TOKEN = os.environ.get("SIDER_TOKEN") or None


class IntegrationTest(unittest.TestCase):
    def setUp(self):
        self.client = sider.SiderClient(*ADDRESS, token=TOKEN, timeout=30)
        self.addCleanup(self.client.close)
        self.addCleanup(self.client.clear, PREFIX)

    def test_values(self):
        c = self.client
        self.assertEqual(c.ping(), "PONG")
        self.assertIsNone(c.get(PREFIX + "missing"))
        c.put(PREFIX + "victim", "alive")
        for value in ("plain", "", "ok\nDEL " + PREFIX + "victim", "a\r\nb", "h\u00e9 \U0001f600", "x" * (1 << 20)):
            self.assertEqual(c.put(PREFIX + "k", value), "OK")
            self.assertEqual(c.get(PREFIX + "k"), value)
        raw = bytes(range(256)) * 4096
        c.put(PREFIX + "raw", raw)
        self.assertEqual(c.get_bytes(PREFIX + "raw"), raw)
        self.assertEqual(c.get(PREFIX + "victim"), "alive")
        self.assertEqual(c.delete(PREFIX + "victim"), "OK")
        self.assertIsNone(c.get(PREFIX + "victim"))
        self.assertEqual(c.delete(PREFIX + "victim"), "OK")

    def test_expiry(self):
        c = self.client
        self.assertEqual(c.put_with_ttl(PREFIX + "t", 100, "v"), "OK")
        self.assertIn(int(c.ttl(PREFIX + "t")), range(95, 101))
        self.assertEqual(c.expire(PREFIX + "t", 500), "1")
        self.assertIn(int(c.ttl(PREFIX + "t")), range(495, 501))
        c.put(PREFIX + "t", "v")
        self.assertEqual(c.ttl(PREFIX + "t"), "-1")
        self.assertEqual(c.ttl(PREFIX + "none"), "-2")
        self.assertEqual(c.expire(PREFIX + "none", 5), "0")

    def test_clear_compact_info(self):
        c = self.client
        for i in range(3):
            c.put(f"{PREFIX}clear:{i}", i)
        self.assertEqual(c.clear(PREFIX + "clear:"), "CLEARED 3")
        self.assertEqual(c.clear(PREFIX + "clear:"), "CLEARED 0")
        self.assertTrue(c.compact().startswith("OK"))
        self.assertIn(":", c.info())

    def test_errors(self):
        with self.assertRaisesRegex(sider.SiderError, "unknown command"):
            self.client.execute("NOSUCHCOMMAND")
        with self.assertRaises(sider.SiderError) as caught:
            self.client.put(PREFIX + "huge", bytes(40 << 20))
        self.assertNotIsInstance(caught.exception, sider.SiderConnectionError)
        self.assertEqual(self.client.put(PREFIX + "k", "v"), "OK")

    def test_authentication(self):
        if TOKEN is None:
            self.skipTest("the server was started without a token")
        with self.assertRaises(sider.SiderAuthError):
            sider.SiderClient(*ADDRESS, token="wrong-" + TOKEN)
        with sider.SiderClient(*ADDRESS) as anonymous:
            with self.assertRaises(sider.SiderAuthError):
                anonymous.get(PREFIX + "k")

    def test_publish_subscribe(self):
        channel = PREFIX + "ch"
        sent = ["one", "two\r\nlines", "\U0001f600", "x" * 100_000]
        with self.client.subscribe(channel) as messages:
            for message in sent:
                self.assertEqual(self.client.publish(channel, message), "PUBLISHED 1")
            self.assertEqual([next(messages) for _ in sent], sent)

            waiting = threading.Thread(target=lambda: list(messages), daemon=True)
            waiting.start()
            self.client.unsubscribe(channel)
            waiting.join(5)
            self.assertFalse(waiting.is_alive())

    def test_heartbeat_is_answered(self):
        self.addCleanup(setattr, sider, "HEARTBEAT_SECONDS", sider.HEARTBEAT_SECONDS)
        sider.HEARTBEAT_SECONDS = 0.1
        with self.client.subscribe(PREFIX + "ch") as messages:
            timer = threading.Timer(0.5, self.client.publish, (PREFIX + "ch", "late"))
            timer.start()
            self.assertEqual(next(messages), "late")
            timer.join()


if __name__ == "__main__":
    unittest.main()
