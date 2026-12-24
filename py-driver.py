"""Python driver and interactive client for the Sider database.

Standard library only, Python 3.9+. Speaks RESP2, so keys and values may contain
any bytes, including newlines.

To use it as a library, copy this file into your project as ``sider.py``::

    from sider import SiderClient

    with SiderClient("localhost", 4000, token="secret") as client:
        client.put("greeting", "hello")
        client.get("greeting")       # "hello"
        client.get("missing")        # None

        with client.subscribe("events") as events:
            for message in events:
                print(message)

Every failure raises a SiderError; no method reports an error by returning it.
"""

import argparse
import os
import socket
import sys
import threading

DEFAULT_HOST = "localhost"
DEFAULT_PORT = 4000
DEFAULT_TIMEOUT = 5.0

# An idle subscription is checked this often, so a server that vanished without
# closing the connection is noticed instead of being waited on forever.
HEARTBEAT_SECONDS = 15.0

_MAX_LINE = 64 * 1024
_MAX_BULK = 512 * 1024 * 1024

# Commands that change nothing and may therefore be sent a second time when the
# connection breaks before the reply arrives.
_READ_ONLY = frozenset(
    b"GET MGET TTL PTTL EXISTS STRLEN TYPE KEYS DBSIZE INFO PING ECHO".split()
)
# Commands that switch a connection out of request/response mode.
_PUSH_MODE = frozenset(b"SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE MONITOR".split())


class SiderError(Exception):
    """The server rejected a command, or a value could not be decoded."""


class SiderConnectionError(SiderError):
    """The server could not be reached, or the connection failed mid-command."""

    timed_out = False


class SiderAuthError(SiderError):
    """The server requires a token, or refused the one supplied."""


def _encode(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (int, float)):
        return str(value).encode("ascii")
    raise TypeError(f"expected str, bytes or a number, got {type(value).__name__}")


def _encode_command(args):
    parts = [b"*%d\r\n" % len(args)]
    for arg in args:
        parts += (b"$%d\r\n" % len(arg), arg, b"\r\n")
    return b"".join(parts)


def _seconds(ttl):
    try:
        # Through str so that 1.5 is refused rather than rounded down.
        seconds = int(str(ttl))
    except ValueError:
        seconds = 0
    if seconds <= 0:
        raise ValueError("ttl must be a positive whole number of seconds")
    return seconds


def _server_error(line):
    message = line.decode("utf-8", "replace")
    if message.split(" ", 1)[0] in ("NOAUTH", "WRONGPASS"):
        return SiderAuthError(message)
    return SiderError(message)


class _Connection:
    """One authenticated socket. Not thread safe; any exception makes it unusable."""

    def __init__(self, host, port, token, timeout):
        self.timeout = timeout
        self._buffer = bytearray()
        try:
            self.sock = socket.create_connection((host, port), timeout)
        except OSError as e:
            raise self._failure(f"cannot connect to {host}:{port}", e) from e
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if token is not None:
                self.authenticate(token)
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _failure(what, cause):
        timed_out = isinstance(cause, socket.timeout)
        error = SiderConnectionError(f"{what}: {'timed out' if timed_out else cause}")
        error.timed_out = timed_out
        return error

    def authenticate(self, token):
        reply = self.call([b"AUTH", _encode(token)])
        if isinstance(reply, SiderError):
            raise SiderAuthError(str(reply))

    def call(self, args):
        """Sends one command and returns its reply. A server error is returned,
        not raised, because the connection is still usable after it."""
        self.send(args)
        return self.read_reply()

    def send(self, args):
        try:
            self.sock.sendall(_encode_command(args))
        except OSError as e:
            raise self._failure("connection lost while sending", e) from e

    def fill(self):
        """Reads whatever has arrived into the buffer, waiting for at least one byte."""
        chunk = self.sock.recv(65536)
        if not chunk:
            raise SiderConnectionError("server closed the connection")
        self._buffer += chunk

    def has_buffered(self):
        return bool(self._buffer)

    def is_stale(self):
        """True if the server has closed this idle connection, or has sent bytes
        nobody asked for, in which case replies can no longer be matched up."""
        if self._buffer:
            return True
        try:
            self.sock.setblocking(False)
            try:
                self.sock.recv(1, socket.MSG_PEEK)
                return True
            except (BlockingIOError, InterruptedError):
                return False
            finally:
                self.sock.settimeout(self.timeout)
        except OSError:
            return True

    def read_reply(self):
        try:
            return self._parse()
        except OSError as e:
            raise self._failure("connection lost while waiting for a reply", e) from e

    def _parse(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode("utf-8", "replace")
        if kind == b"-":
            return _server_error(rest)
        if kind not in (b":", b"$", b"*"):
            raise SiderConnectionError(f"protocol error: unexpected reply {line[:32]!r}")
        try:
            number = int(rest)
        except ValueError:
            raise SiderConnectionError(f"protocol error: bad number {line[:32]!r}") from None
        if kind == b":":
            return number
        if number == -1:
            return None
        if number < 0 or number > _MAX_BULK:
            raise SiderConnectionError(f"protocol error: bad length {number}")
        if kind == b"*":
            return [self._parse() for _ in range(number)]
        data = self._take(number + 2)
        if data[-2:] != b"\r\n":
            raise SiderConnectionError("protocol error: value is not terminated")
        return data[:-2]

    def _line(self):
        searched = 0
        while True:
            end = self._buffer.find(b"\r\n", searched)
            if end >= 0:
                return self._take(end + 2)[:-2]
            if len(self._buffer) > _MAX_LINE:
                raise SiderConnectionError("protocol error: reply line too long")
            searched = max(0, len(self._buffer) - 1)
            self.fill()

    def _take(self, count):
        while len(self._buffer) < count:
            self.fill()
        data = bytes(memoryview(self._buffer)[:count])
        del self._buffer[:count]
        return data

    def close(self):
        self.sock.close()


class Subscription:
    """Iterator over the messages published to one channel.

    It has its own connection, so the client that created it stays usable. The
    loop ends after close(), which any thread may call. If the connection is lost
    the loop raises SiderConnectionError: messages published until you subscribe
    again are gone, so that is not hidden by reconnecting silently.
    """

    def __init__(self, client, channel, binary):
        self.channel = channel
        self._client = client
        self._binary = binary
        self._closed = False
        self._lock = threading.RLock()  # held while the socket is being read
        self._conn = client._open()
        try:
            reply = self._conn.call([b"SUBSCRIBE", _encode(channel)])
            if isinstance(reply, SiderError):
                raise reply
            if not isinstance(reply, list) or reply[:1] != [b"subscribe"]:
                raise SiderConnectionError("protocol error: unexpected reply to SUBSCRIBE")
        except BaseException:
            self._conn.close()
            raise

    def __iter__(self):
        return self

    def __next__(self):
        with self._lock:
            try:
                while not self._closed:
                    self._wait_for_data()
                    reply = self._conn.read_reply()
                    if isinstance(reply, SiderError):
                        raise reply
                    if isinstance(reply, list) and len(reply) == 3 and reply[0] == b"message":
                        # A malformed message must not end the subscription, so
                        # text mode replaces what it cannot decode.
                        return reply[2] if self._binary else reply[2].decode("utf-8", "replace")
            except SiderConnectionError:
                if not self._closed:
                    self.close()
                    raise
            except BaseException:
                self.close()
                raise
        raise StopIteration

    def _wait_for_data(self):
        conn = self._conn
        if conn.has_buffered():
            return
        try:
            conn.sock.settimeout(HEARTBEAT_SECONDS)
            try:
                conn.fill()
            except socket.timeout:
                conn.sock.settimeout(conn.timeout or HEARTBEAT_SECONDS)
                conn.send([b"PING"])
                conn.fill()
            conn.sock.settimeout(conn.timeout)
        except OSError as e:
            raise conn._failure("subscription lost", e) from e

    def close(self):
        """Ends the subscription. Safe to call from another thread, and twice."""
        self._closed = True
        try:
            # Wakes a thread blocked in __next__. The descriptor itself is closed
            # only once that thread has let go of it.
            self._conn.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        with self._lock:
            self._conn.close()
        self._client._forget(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()


class SiderClient:
    """A client for one Sider server.

    Threads may share a client: commands are serialised by a lock. Processes may
    not, so create the client after forking.

    timeout is in seconds and applies to connecting and to each wait for the
    server; None waits forever.

    A broken connection is reopened by the next command. A command whose reply
    was lost is repeated only if it is read-only. A write in that position raises
    SiderConnectionError, because it may or may not have been applied.
    """

    def __init__(self, host=DEFAULT_HOST, port=DEFAULT_PORT, token=None,
                 auto_connect=True, timeout=DEFAULT_TIMEOUT):
        if timeout is not None and timeout <= 0:
            raise ValueError("timeout must be positive or None")
        self.host = host
        self.port = port
        self.token = token or None
        self.timeout = timeout
        self._conn = None
        self._lock = threading.Lock()
        self._subscriptions = set()
        self._subscriptions_lock = threading.Lock()
        if auto_connect:
            self.connect()

    # Connection

    def connect(self):
        """Opens a new connection and authenticates. Returns True or raises."""
        with self._lock:
            self._drop()
            self._conn = self._open()
        return True

    def is_connected(self):
        return self._conn is not None

    def auth(self, token):
        """Authenticates, and uses this token for later connections."""
        with self._lock:
            if self._conn is not None and self._conn.is_stale():
                self._drop()
            if self._conn is None:
                self._conn = _Connection(self.host, self.port, token, self.timeout)
            else:
                try:
                    self._conn.authenticate(token)
                except SiderAuthError:
                    raise
                except BaseException:
                    self._drop()
                    raise
            self.token = token
        return "OK"

    def close(self):
        """Closes the connection and every subscription made from this client."""
        with self._subscriptions_lock:
            subscriptions = list(self._subscriptions)
        for subscription in subscriptions:
            subscription.close()
        with self._lock:
            self._drop()

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()

    def _open(self):
        return _Connection(self.host, self.port, self.token, self.timeout)

    def _drop(self):
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _forget(self, subscription):
        with self._subscriptions_lock:
            self._subscriptions.discard(subscription)

    # Commands

    def execute(self, *args):
        """Sends any request/response command, e.g. execute("SET", key, value, "NX").

        Returns the RESP reply as is: str for a status, bytes for a value, int,
        list, or None.
        """
        encoded = [_encode(arg) for arg in args]
        if not encoded:
            raise ValueError("no command given")
        name = encoded[0].upper()
        if name in _PUSH_MODE:
            raise ValueError("use subscribe() and unsubscribe() for channels")
        with self._lock:
            reply = self._call(encoded, name in _READ_ONLY)
        if isinstance(reply, SiderError):
            raise reply
        return reply

    def _call(self, encoded, repeatable):
        if self._conn is not None and self._conn.is_stale():
            self._drop()
        reused = self._conn is not None
        if not reused:
            self._conn = self._open()
        try:
            return self._conn.call(encoded)
        except SiderConnectionError as e:
            self._drop()
            if not repeatable:
                error = SiderConnectionError(f"{e}; the command may or may not have been applied")
                error.timed_out = e.timed_out
                raise error from e
            if e.timed_out or not reused:
                raise
        except BaseException:
            # For example KeyboardInterrupt: an unread reply would otherwise be
            # taken for the answer to the next command.
            self._drop()
            raise
        self._conn = self._open()
        try:
            return self._conn.call(encoded)
        except BaseException:
            self._drop()
            raise

    def put(self, key, value):
        """Stores a value without expiry. Returns "OK"."""
        return self.execute("SET", key, value)

    def put_with_ttl(self, key, ttl_seconds, value):
        """Stores a value that expires after ttl_seconds. Returns "OK"."""
        return self.execute("SET", key, value, "EX", _seconds(ttl_seconds))

    def get(self, key):
        """Returns the value as str, or None if the key does not exist."""
        value = self.get_bytes(key)
        if value is None:
            return None
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError as e:
            raise SiderError("value is not UTF-8 text; read it with get_bytes()") from e

    def get_bytes(self, key):
        """Returns the value as bytes, or None if the key does not exist."""
        return self.execute("GET", key)

    def delete(self, key):
        """Deletes a key. Returns "OK" whether or not it existed."""
        self.execute("DEL", key)
        return "OK"

    def expire(self, key, ttl_seconds):
        """Sets a new expiry. Returns "1", or "0" if the key does not exist."""
        return str(self.execute("EXPIRE", key, _seconds(ttl_seconds)))

    def ttl(self, key):
        """Returns the seconds left as a string: "-1" without expiry, "-2" if missing."""
        return str(self.execute("TTL", key))

    def clear(self, prefix):
        """Deletes every key starting with prefix. Returns "CLEARED <count>"."""
        return f"CLEARED {self.execute('CLEAR', prefix)}"

    def subscribe(self, channel, binary=False):
        """Subscribes to a channel and returns a Subscription to iterate over.

        The server has confirmed the subscription by the time this returns.
        Messages are str, or bytes if binary is true.
        """
        subscription = Subscription(self, channel, binary)
        with self._subscriptions_lock:
            self._subscriptions.add(subscription)
        return subscription

    def unsubscribe(self, channel):
        """Ends this client's subscriptions to a channel."""
        with self._subscriptions_lock:
            matching = [s for s in self._subscriptions if _encode(s.channel) == _encode(channel)]
        for subscription in matching:
            subscription.close()
        return f"UNSUBSCRIBED {channel}"

    def publish(self, channel, message):
        """Publishes a message. Returns "PUBLISHED <subscribers reached>"."""
        return f"PUBLISHED {self.execute('PUBLISH', channel, message)}"

    def compact(self):
        return self.execute("COMPACT")

    def ping(self):
        return self.execute("PING")

    def info(self):
        return self.execute("INFO").decode("utf-8", "replace")


# Interactive client

_HELP = """\
  AUTH <token>             Authenticate
  PING                     Health check
  INFO                     Server statistics
  PUT <key> <value>        Store a value
  PUTEX <key> <ttl> <val>  Store a value that expires after ttl seconds
  GET <key>                Read a value
  DEL <key>                Delete a key
  EXPIRE <key> <ttl>       Set the expiry in seconds
  TTL <key>                Read the remaining seconds
  CLEAR <prefix>           Delete keys by prefix
  SUBSCRIBE <channel>      Print messages until Ctrl-C
  PUBLISH <channel> <msg>  Publish a message
  COMPACT                  Trigger compaction
  CONNECT <host> [port] [token]
  EXIT"""


def _cli_get(client, key):
    value = client.get_bytes(key)
    return "(nil)" if value is None else value.decode("utf-8", "backslashreplace")


def _cli_subscribe(client, channel):
    with client.subscribe(channel) as messages:
        print(f"SUBSCRIBED {channel} (Ctrl-C to stop)", flush=True)
        try:
            for message in messages:
                print(f"MESSAGE {channel} {message}", flush=True)
        except KeyboardInterrupt:
            print()
    return f"UNSUBSCRIBED {channel}"


# name: (number of arguments, handler). The last argument is the rest of the line.
_CLI_COMMANDS = {
    "AUTH": (1, SiderClient.auth),
    "PING": (0, SiderClient.ping),
    "INFO": (0, SiderClient.info),
    "PUT": (2, SiderClient.put),
    "PUTEX": (3, SiderClient.put_with_ttl),
    "GET": (1, _cli_get),
    "DEL": (1, SiderClient.delete),
    "EXPIRE": (2, SiderClient.expire),
    "TTL": (1, SiderClient.ttl),
    "CLEAR": (1, SiderClient.clear),
    "SUBSCRIBE": (1, _cli_subscribe),
    "PUBLISH": (2, SiderClient.publish),
    "COMPACT": (0, SiderClient.compact),
}


def _cli_connect(client):
    try:
        client.connect()
        print(f"Connected to {client.host}:{client.port}")
    except SiderError as e:
        print(f"Error: {e}")


def run_cli(host, port, token=None):
    """Reads commands from standard input until EXIT or end of file."""
    client = SiderClient(host, port, token, auto_connect=False)
    _cli_connect(client)
    print("Type HELP for commands, EXIT to quit.")
    try:
        while True:
            try:
                line = input(f"{client.host}:{client.port}> ").strip()
            except EOFError:
                print()
                return
            except KeyboardInterrupt:
                print("\nType EXIT to quit.")
                continue
            if not line:
                continue
            name = line.split(None, 1)[0].upper()
            try:
                if name in ("EXIT", "QUIT"):
                    return
                if name == "HELP":
                    print(_HELP)
                elif name == "CONNECT":
                    parts = line.split()
                    if not 2 <= len(parts) <= 4:
                        print("Usage: CONNECT <host> [port] [token]")
                        continue
                    client.close()
                    client = SiderClient(
                        parts[1],
                        int(parts[2]) if len(parts) > 2 else DEFAULT_PORT,
                        parts[3] if len(parts) > 3 else None,
                        auto_connect=False,
                    )
                    _cli_connect(client)
                elif name in _CLI_COMMANDS:
                    count, handler = _CLI_COMMANDS[name]
                    args = line.split(None, count)[1:]
                    if len(args) != count:
                        print(f"Error: {name} takes {count} argument(s); see HELP")
                        continue
                    print(handler(client, *args))
                else:
                    print(f"Unknown command: {name}")
            except (SiderError, ValueError) as e:
                print(f"Error: {e}")
            except KeyboardInterrupt:
                print("\nInterrupted.")
    finally:
        client.close()


def main(argv=None):
    env = os.environ
    parser = argparse.ArgumentParser(description="Interactive client for the Sider database")
    parser.add_argument("--host", default=env.get("SIDER_HOST") or DEFAULT_HOST,
                        help="server host (env SIDER_HOST, default localhost)")
    parser.add_argument("--port", type=int, default=env.get("SIDER_PORT") or DEFAULT_PORT,
                        help="server port (env SIDER_PORT, default 4000)")
    parser.add_argument("--token", "-t", default=None,
                        help="auth token; prefer env SIDER_TOKEN, which process listings do not show")
    args = parser.parse_args(argv)
    run_cli(args.host, args.port, args.token or env.get("SIDER_TOKEN"))


if __name__ == "__main__":
    sys.exit(main())
