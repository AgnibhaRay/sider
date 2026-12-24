"""Tests for py-driver.py against an in-process fake RESP2 server.

Run: python3 drivers/test_python_driver.py
"""

import importlib.util
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.dont_write_bytecode = True

DRIVER = pathlib.Path(__file__).resolve().parent.parent / "py-driver.py"


def load_driver():
    spec = importlib.util.spec_from_file_location("sider", DRIVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sider = load_driver()


def bulk(data):
    return b"$-1\r\n" if data is None else b"$%d\r\n%s\r\n" % (len(data), data)


class FakeServer:
    """Enough of a RESP2 server for the driver, with faults that can be switched on."""

    def __init__(self, token=None):
        self.token = token
        self.store = {}
        self.received = []          # every command, as a list of bytes
        self.connections = 0
        self.fragment = 0           # send replies in pieces of this many bytes
        self.drop_before_reply = 0  # close instead of answering, this many times
        self.silent = False         # read commands but never answer
        self.canned = {}            # command name -> raw reply
        self.subscribers = {}
        self._lock = threading.Lock()
        self._sockets = set()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                sock, _ = self._listener.accept()
            except OSError:
                return
            with self._lock:
                self.connections += 1
                self._sockets.add(sock)
            threading.Thread(target=self._serve, args=(sock,), daemon=True).start()

    def _serve(self, sock):
        reader = sock.makefile("rb")
        state = {"authenticated": self.token is None}
        try:
            while True:
                header = reader.readline()
                if not header:
                    return
                assert header[:1] == b"*", header
                args = []
                for _ in range(int(header[1:])):
                    length = int(reader.readline()[1:])
                    args.append(reader.read(length))
                    assert reader.read(2) == b"\r\n"
                with self._lock:
                    self.received.append(args)
                    dropping = self.drop_before_reply > 0
                    if dropping:
                        self.drop_before_reply -= 1
                if dropping:
                    return
                if not self.silent:
                    self._send(sock, self._reply(sock, state, args))
        except (OSError, ValueError):
            pass
        finally:
            with self._lock:
                self._sockets.discard(sock)
                for sockets in self.subscribers.values():
                    sockets.discard(sock)
            reader.close()
            sock.close()

    def _send(self, sock, data):
        if not self.fragment:
            sock.sendall(data)
            return
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for i in range(0, len(data), self.fragment):
            sock.sendall(data[i:i + self.fragment])
            time.sleep(0.0005)

    def _reply(self, sock, state, args):
        name = args[0].upper()
        if name == b"AUTH":
            state["authenticated"] = args[1] == self.token
            return b"+OK\r\n" if state["authenticated"] else b"-ERR invalid password\r\n"
        if name == b"PING":
            return b"*2\r\n$4\r\npong\r\n$0\r\n\r\n" if state.get("push") else b"+PONG\r\n"
        if not state["authenticated"]:
            return b"-NOAUTH Authentication required.\r\n"
        if name in self.canned:
            return self.canned[name]
        if name == b"SET":
            self.store[args[1]] = args[2]
            return b"+OK\r\n"
        if name == b"GET":
            return bulk(self.store.get(args[1]))
        if name == b"DEL":
            return b":%d\r\n" % (self.store.pop(args[1], None) is not None)
        if name == b"SUBSCRIBE":
            state["push"] = True
            with self._lock:
                self.subscribers.setdefault(args[1], set()).add(sock)
            return b"*3\r\n" + bulk(b"subscribe") + bulk(args[1]) + b":1\r\n"
        if name == b"PUBLISH":
            with self._lock:
                targets = list(self.subscribers.get(args[1], ()))
            for target in targets:
                self._send(target, b"*3\r\n" + bulk(b"message") + bulk(args[1]) + bulk(args[2]))
            return b":%d\r\n" % len(targets)
        return b"-ERR unknown command\r\n"

    def names(self):
        return [args[0] for args in self.received]

    def drop_connections(self):
        with self._lock:
            sockets = list(self._sockets)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self):
        self._listener.close()
        self.drop_connections()


class DriverTest(unittest.TestCase):
    def start(self, token=None, **client_args):
        server = FakeServer(token)
        self.addCleanup(server.close)
        client_args.setdefault("token", token)
        client_args.setdefault("timeout", 5)
        client = sider.SiderClient("127.0.0.1", server.port, **client_args)
        self.addCleanup(client.close)
        return server, client

    # Values

    def test_newline_in_a_value_is_data_not_a_command(self):
        server, client = self.start()
        client.put("victim", "alive")
        self.assertEqual(client.put("note", "ok\nDEL victim"), "OK")
        client.put("note2", "ok\r\n*2\r\n$3\r\nDEL\r\n$6\r\nvictim\r\n")
        self.assertEqual(client.get("note"), "ok\nDEL victim")
        self.assertEqual(client.get("note2"), "ok\r\n*2\r\n$3\r\nDEL\r\n$6\r\nvictim\r\n")
        self.assertEqual(client.get("victim"), "alive")
        self.assertNotIn(b"DEL", server.names())

    def test_large_value_and_following_reply_stay_in_step(self):
        _, client = self.start()
        big = "0123456789abcdef" * (1024 * 1024 // 16)
        client.put("big", big)
        client.put("small", "s")
        for _ in range(3):
            self.assertEqual(client.get("big"), big)
            self.assertEqual(client.get("small"), "s")

    def test_replies_arriving_in_fragments(self):
        server, client = self.start()
        values = ["", "a", "x\r\ny", "\r", "h\u00e9llo \U0001f600", "z" * 300]
        for size in (1, 2, 3, 7):
            server.fragment = size
            for value in values:
                self.assertEqual(client.put("k", value), "OK")
                self.assertEqual(client.get("k"), value)
            self.assertIsNone(client.get("missing"))

    def test_unicode_and_binary(self):
        server, client = self.start()
        client.put("cl\u00e9 \u6771\u4eac", "\U0001f600 na\u00efve")
        self.assertEqual(client.get("cl\u00e9 \u6771\u4eac"), "\U0001f600 na\u00efve")
        raw = bytes(range(256))
        client.put("raw", raw)
        self.assertEqual(client.get_bytes("raw"), raw)
        with self.assertRaises(sider.SiderError):
            client.get("raw")
        self.assertEqual(client.ping(), "PONG")
        client.put("n", 42)
        self.assertEqual(server.store[b"n"], b"42")

    def test_missing_key_is_none_but_literal_nil_text_is_not(self):
        _, client = self.start()
        self.assertIsNone(client.get("nope"))
        self.assertIsNone(client.get_bytes("nope"))
        client.put("k", "(nil)")
        self.assertEqual(client.get("k"), "(nil)")

    def test_unsupported_values_are_refused_before_sending(self):
        server, client = self.start()
        for bad in (None, {"a": 1}, ["x"]):
            with self.assertRaises(TypeError):
                client.put("k", bad)
        with self.assertRaises(ValueError):
            client.put("k", "\ud800")
        for ttl in (0, -1, 1.5, "soon", None):
            with self.assertRaises(ValueError):
                client.put_with_ttl("k", ttl, "v")
        self.assertEqual(server.received, [])

    # Commands and return values

    def test_command_mapping_and_return_values(self):
        server, client = self.start()
        server.canned = {
            b"EXPIRE": b":1\r\n", b"TTL": b":-1\r\n", b"CLEAR": b":3\r\n",
            b"COMPACT": b"+OK\r\n", b"INFO": bulk(b"# Sider\r\nkeys:1\r\n"),
        }
        self.assertEqual(client.put_with_ttl("k", 60, "v"), "OK")
        self.assertEqual(client.expire("k", 30), "1")
        self.assertEqual(client.ttl("k"), "-1")
        self.assertEqual(client.clear("p-"), "CLEARED 3")
        self.assertEqual(client.publish("ch", "m"), "PUBLISHED 0")
        self.assertEqual(client.delete("absent"), "OK")
        self.assertEqual(client.compact(), "OK")
        self.assertEqual(client.info(), "# Sider\r\nkeys:1\r\n")
        self.assertEqual(server.received, [
            [b"SET", b"k", b"v", b"EX", b"60"], [b"EXPIRE", b"k", b"30"], [b"TTL", b"k"],
            [b"CLEAR", b"p-"], [b"PUBLISH", b"ch", b"m"], [b"DEL", b"absent"], [b"COMPACT"], [b"INFO"],
        ])

    def test_execute_returns_raw_replies(self):
        server, client = self.start()
        server.canned = {b"MGET": b"*3\r\n$1\r\na\r\n$-1\r\n:7\r\n"}
        self.assertEqual(client.execute("mget", "a", "b", "c"), [b"a", None, 7])
        with self.assertRaises(ValueError):
            client.execute("subscribe", "ch")

    def test_server_error_raises_and_connection_survives(self):
        server, client = self.start()
        server.canned = {b"SET": b"-ERR storage write failed\r\n"}
        with self.assertRaisesRegex(sider.SiderError, "storage write failed"):
            client.put("k", "v")
        self.assertEqual(client.ping(), "PONG")
        self.assertEqual(server.connections, 1)

    # Authentication

    def test_auth(self):
        server, client = self.start(token=b"s3cret")
        self.assertEqual(client.put("k", "v"), "OK")
        with self.assertRaisesRegex(sider.SiderAuthError, "invalid password"):
            sider.SiderClient("127.0.0.1", server.port, token="wrong")
        anonymous = sider.SiderClient("127.0.0.1", server.port)
        self.addCleanup(anonymous.close)
        with self.assertRaises(sider.SiderAuthError):
            anonymous.get("k")
        self.assertEqual(anonymous.auth("s3cret"), "OK")
        server.drop_connections()
        self.assertEqual(anonymous.get("k"), "v")  # reconnects with the token
        with self.assertRaises(sider.SiderAuthError):
            anonymous.auth("wrong")

    # Connection failures

    def test_unreachable_server_raises(self):
        with socket.create_server(("127.0.0.1", 0)) as s:
            port = s.getsockname()[1]
        with self.assertRaises(sider.SiderConnectionError):
            sider.SiderClient("127.0.0.1", port)
        client = sider.SiderClient("127.0.0.1", port, auto_connect=False)
        self.assertFalse(client.is_connected())
        with self.assertRaises(sider.SiderConnectionError):
            client.put("k", "v")

    def test_write_on_a_connection_closed_while_idle_reconnects(self):
        server, client = self.start()
        client.put("k", "1")
        server.drop_connections()
        time.sleep(0.05)
        self.assertEqual(client.put("k", "2"), "OK")
        self.assertEqual(client.get("k"), "2")
        self.assertEqual(server.connections, 2)

    def test_write_with_a_lost_reply_is_not_repeated(self):
        server, client = self.start()
        client.ping()
        server.drop_before_reply = 1
        with self.assertRaisesRegex(sider.SiderConnectionError, "may or may not"):
            client.execute("INCR", "counter")
        self.assertEqual(server.names().count(b"INCR"), 1)
        self.assertEqual(client.ping(), "PONG")

    def test_read_with_a_lost_reply_is_repeated_once(self):
        server, client = self.start()
        client.put("k", "v")
        server.drop_before_reply = 1
        self.assertEqual(client.get("k"), "v")
        server.drop_before_reply = 2
        with self.assertRaises(sider.SiderConnectionError):
            client.get("k")
        self.assertEqual(server.names().count(b"GET"), 4)

    def test_late_reply_is_never_given_to_the_next_command(self):
        server, client = self.start(timeout=0.2)
        client.put("a", "A")
        client.put("b", "B")
        server.silent = True
        with self.assertRaises(sider.SiderConnectionError) as caught:
            client.get("a")
        self.assertTrue(caught.exception.timed_out)
        self.assertEqual(server.names().count(b"GET"), 1)
        server.silent = False
        self.assertEqual(client.get("b"), "B")
        self.assertEqual(server.connections, 2)

    def test_interrupted_command_does_not_desynchronise(self):
        server, client = self.start()
        client.put("a", "A")
        client.put("b", "B")
        connection = client._conn

        def interrupted():
            del connection.read_reply
            raise KeyboardInterrupt

        connection.read_reply = interrupted
        with self.assertRaises(KeyboardInterrupt):
            client.get("a")
        self.assertFalse(client.is_connected())
        self.assertEqual(client.get("b"), "B")

    def test_malformed_replies_raise(self):
        server, client = self.start()
        for raw in (b"$abc\r\n", b"$-2\r\n", b"$1\r\nabc\r\n", b"HTTP/1.1 400\r\n", b"\r\n",
                    b"$99999999999\r\n", b"+" + b"x" * 70000):
            server.canned = {b"SET": raw}
            with self.assertRaisesRegex(sider.SiderConnectionError, "protocol error"):
                client.put("k", "v")
            server.canned = {}
            self.assertEqual(client.put("k", "v"), "OK")

    def test_threads_sharing_a_client(self):
        _, client = self.start()
        wrong = []

        def work(n):
            for i in range(50):
                value = f"{n}-{i}\n" * (n + 1)
                client.put(f"k{n}", value)
                if client.get(f"k{n}") != value:
                    wrong.append((n, i))

        threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertFalse(any(t.is_alive() for t in threads))
        self.assertEqual(wrong, [])

    def test_context_manager_closes(self):
        _, client = self.start()
        with client as c:
            self.assertTrue(c.is_connected())
        self.assertFalse(client.is_connected())

    # Subscriptions

    def test_subscribe_yields_messages_and_client_stays_usable(self):
        server, client = self.start(token=b"tok")
        sent = ["one", "two\r\nlines", "\U0001f600", "x" * 200_000, ""]
        with client.subscribe("ch") as messages:
            for message in sent:
                self.assertEqual(client.publish("ch", message), "PUBLISHED 1")
            self.assertEqual([next(messages) for _ in sent], sent)
            client.publish("ch", b"\xff!")
            self.assertEqual(next(messages), "\ufffd!")
            server.fragment = 1
            client.publish("ch", "slow")
            self.assertEqual(next(messages), "slow")
        self.assertEqual(list(messages), [])

    def test_binary_subscription(self):
        _, client = self.start()
        with client.subscribe("ch", binary=True) as messages:
            client.publish("ch", b"\xff\x00\r\n")
            self.assertEqual(next(messages), b"\xff\x00\r\n")

    def assert_stops_waiting(self, client, stop):
        messages = client.subscribe("ch")
        result = []
        thread = threading.Thread(target=lambda: result.append(list(messages)), daemon=True)
        thread.start()
        time.sleep(0.05)
        stop(messages)
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [[]])

    def test_a_waiting_subscriber_can_be_stopped_from_another_thread(self):
        _, client = self.start()
        self.assert_stops_waiting(client, lambda messages: messages.close())
        self.assert_stops_waiting(client, lambda _: client.unsubscribe("ch"))
        self.assert_stops_waiting(client, lambda _: client.close())

    def test_lost_subscription_raises(self):
        server, client = self.start()
        messages = client.subscribe("ch")
        server.drop_connections()
        with self.assertRaises(sider.SiderConnectionError):
            next(messages)

    def test_subscription_heartbeat(self):
        self.addCleanup(setattr, sider, "HEARTBEAT_SECONDS", sider.HEARTBEAT_SECONDS)
        sider.HEARTBEAT_SECONDS = 0.1
        server, client = self.start(timeout=0.2)
        messages = client.subscribe("ch")
        timer = threading.Timer(0.35, client.publish, ("ch", "after idling"))
        timer.start()
        self.assertEqual(next(messages), "after idling")
        timer.join()
        self.assertIn(b"PING", server.names())
        server.silent = True
        started = time.monotonic()
        with self.assertRaises(sider.SiderConnectionError):
            next(messages)
        self.assertLess(time.monotonic() - started, 2)

    def test_subscribe_refused(self):
        server, _ = self.start(token=b"tok")
        anonymous = sider.SiderClient("127.0.0.1", server.port)
        self.addCleanup(anonymous.close)
        with self.assertRaises(sider.SiderAuthError):
            anonymous.subscribe("ch")

    # Packaging and CLI

    def test_copied_as_sider_py_it_imports_as_the_readme_says(self):
        with tempfile.TemporaryDirectory() as directory:
            shutil.copy(DRIVER, os.path.join(directory, "sider.py"))
            subprocess.run(
                [sys.executable, "-B", "-c", "from sider import SiderClient, SiderError"],
                cwd=directory, check=True, timeout=30)

    def run_cli(self, args, env, typed):
        clean = {k: v for k, v in os.environ.items() if not k.startswith("SIDER_")}
        clean.update(env, PYTHONIOENCODING="utf-8")
        return subprocess.run([sys.executable, "-B", str(DRIVER), *args], env=clean, timeout=30,
                              input=typed.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def test_cli_uses_environment_and_ends_at_end_of_input(self):
        server, _ = self.start(token=b"tok")
        env = {"SIDER_HOST": "127.0.0.1", "SIDER_PORT": str(server.port), "SIDER_TOKEN": "tok"}
        done = self.run_cli([], env, "PUT k some  value\nGET k\nGET none\nPUTEX k zero v\nBOGUS\nPUT k\n")
        output = done.stdout.decode()
        self.assertEqual(done.returncode, 0, done.stderr.decode())
        self.assertIn(f"Connected to 127.0.0.1:{server.port}", output)
        for expected in ("> OK\n", "> some  value\n", "> (nil)\n", "Error: ttl must be", "Unknown command: BOGUS",
                         "Error: PUT takes 2"):
            self.assertIn(expected, output)
        self.assertEqual(server.store[b"k"], b"some  value")

    def test_cli_defaults_to_localhost_4000(self):
        self.assertEqual((sider.DEFAULT_HOST, sider.DEFAULT_PORT), ("localhost", 4000))
        self.assertNotRegex(DRIVER.read_text(encoding="utf-8"), r"\b\d+\.\d+\.\d+\.\d+\b")


if __name__ == "__main__":
    unittest.main()
