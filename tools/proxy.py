"""A fault-injecting TCP proxy for replication tests.

Sits between a replica and its master and lets a test simulate network trouble:
    sever()          abruptly close every connection through the proxy (a cable pull / reset)
    pause()/resume() stall traffic in BOTH directions without losing a byte (a frozen link or
                     long delay); data is delivered, in order, once resumed
    refuse(True)     reject new connections (master unreachable)
Bytes are never dropped or reordered: TCP guarantees neither, so a faithful simulation must not
either. A real network failure shows up as a broken or stalled connection, which is what these model.
"""
from __future__ import annotations

import socket
import threading


class Proxy:
    def __init__(self, target_port: int, target_host: str = "127.0.0.1"):
        self.target = (target_host, target_port)
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(16)
        self.port = self._listener.getsockname()[1]
        self._lock = threading.Lock()
        self._pairs: list[tuple[socket.socket, socket.socket]] = []
        self._running = threading.Event()
        self._running.set()
        self._flowing = threading.Event()
        self._flowing.set()
        self._refuse = False
        self.connections = 0
        self.bytes_forwarded = 0
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    # ---- controls ----------------------------------------------------------------------------
    def sever(self) -> None:
        with self._lock:
            pairs, self._pairs = self._pairs, []
        for a, b in pairs:
            for s in (a, b):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                s.close()

    def pause(self) -> None:
        self._flowing.clear()

    def resume(self) -> None:
        self._flowing.set()

    def refuse(self, on: bool = True) -> None:
        self._refuse = on
        if on:
            self.sever()

    def close(self) -> None:
        self._running.clear()
        self._flowing.set()
        self.sever()
        try:
            self._listener.close()
        except OSError:
            pass

    # ---- internals ---------------------------------------------------------------------------
    def _accept_loop(self) -> None:
        while self._running.is_set():
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            if self._refuse:
                client.close()
                continue
            try:
                upstream = socket.create_connection(self.target, timeout=5)
            except OSError:
                client.close()
                continue
            for s in (client, upstream):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                s.settimeout(None)
            with self._lock:
                self._pairs.append((client, upstream))
                self.connections += 1
            threading.Thread(target=self._pipe, args=(client, upstream), daemon=True).start()
            threading.Thread(target=self._pipe, args=(upstream, client), daemon=True).start()

    def _pipe(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while self._running.is_set():
                data = src.recv(65536)
                if not data:
                    break
                self._flowing.wait()  # a paused link holds the data here, then delivers it unchanged
                dst.sendall(data)
                self.bytes_forwarded += len(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    s.close()
                except OSError:
                    pass
