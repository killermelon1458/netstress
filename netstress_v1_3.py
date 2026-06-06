#!/usr/bin/env python3
"""
netstress.py - Cross-platform network stress/probe harness.

Design:
  - One script can run as a server or as a client/controller.
  - Python handles TCP/UDP probes, scheduling, logging, and summary classification.
  - iperf3, when installed, is used for high-throughput load generation.
  - Raw data is stored as JSON Lines plus iperf3 JSON files.
  - Works on Linux and Windows for core socket tests.
  - Linux/Windows interface counters are collected best-effort when possible.

Typical isolated test:
  Server:
    python netstress.py server

  Client:
    python netstress.py client --servers 10.77.77.1 --profile quick

Install recommended:
  Linux:
    sudo apt install iperf3
  Windows:
    Install iperf3 and make sure iperf3.exe is in PATH, or pass --iperf3 C:\\path\\iperf3.exe

Notes:
  - Use static IPs for clean isolated switch testing.
  - Run the same profile against direct cable, known-good switch, and suspect switch.
  - The "stress" profile runs until Ctrl+C.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime as _dt
import json
import os
import platform
import queue
import random
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple


VERSION = "1.3.0"

DEFAULT_IPERF_PORT = 5201
DEFAULT_TCP_ECHO_PORT = 5202
DEFAULT_UDP_ECHO_PORT = 5203

TCP_MAGIC = b"NST1"
UDP_MAGIC = b"NSU1"

TCP_FRAME = struct.Struct("!4sQQ")  # magic, seq, send_ns
UDP_FRAME = struct.Struct("!4sQQ")  # magic, seq, send_ns

JSON_SEPARATORS = (",", ":")


def now_epoch() -> float:
    return time.time()


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def mono_ns() -> int:
    return time.monotonic_ns()


def safe_name(s: str) -> str:
    return "".join(c if c.isalnum() or c in "._-" else "_" for c in s)


def split_servers(value: str) -> List[str]:
    result: List[str] = []
    for chunk in value.replace(";", ",").split(","):
        chunk = chunk.strip()
        if chunk:
            result.append(chunk)
    if not result:
        raise argparse.ArgumentTypeError("At least one server is required")
    return result


def percentile(values: List[float], pct: float) -> Optional[float]:
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    values_sorted = sorted(values)
    k = (len(values_sorted) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(values_sorted) - 1)
    if f == c:
        return values_sorted[f]
    return values_sorted[f] * (c - k) + values_sorted[c] * (k - f)


class JsonlLogger:
    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self.f = path.open("a", encoding="utf-8", buffering=1)

    def write(self, event: Dict[str, Any]) -> None:
        event.setdefault("ts", now_epoch())
        event.setdefault("iso", now_iso())
        line = json.dumps(event, separators=JSON_SEPARATORS, ensure_ascii=False)
        with self.lock:
            self.f.write(line + "\n")

    def close(self) -> None:
        with self.lock:
            self.f.flush()
            self.f.close()


@dataclasses.dataclass
class ProbeStats:
    sent: int = 0
    received: int = 0
    lost: int = 0
    duplicates: int = 0
    out_of_order: int = 0
    timeouts: int = 0
    disconnects: int = 0
    reconnects: int = 0
    send_errors: int = 0
    recv_errors: int = 0
    late_50ms: int = 0
    late_100ms: int = 0
    late_250ms: int = 0
    late_1000ms: int = 0
    latencies_ms: List[float] = dataclasses.field(default_factory=list)
    max_gap_s: float = 0.0
    last_receive_ts: Optional[float] = None

    def record_latency(self, rtt_ms: float) -> None:
        self.latencies_ms.append(rtt_ms)
        if rtt_ms >= 50:
            self.late_50ms += 1
        if rtt_ms >= 100:
            self.late_100ms += 1
        if rtt_ms >= 250:
            self.late_250ms += 1
        if rtt_ms >= 1000:
            self.late_1000ms += 1
        t = now_epoch()
        if self.last_receive_ts is not None:
            self.max_gap_s = max(self.max_gap_s, t - self.last_receive_ts)
        self.last_receive_ts = t

    def summary(self) -> Dict[str, Any]:
        attempts = self.sent
        received = self.received
        lost = self.lost
        loss_pct = (lost / attempts * 100.0) if attempts else 0.0
        lat = self.latencies_ms
        return {
            "sent": self.sent,
            "received": self.received,
            "lost": self.lost,
            "loss_pct": loss_pct,
            "duplicates": self.duplicates,
            "out_of_order": self.out_of_order,
            "timeouts": self.timeouts,
            "disconnects": self.disconnects,
            "reconnects": self.reconnects,
            "send_errors": self.send_errors,
            "recv_errors": self.recv_errors,
            "late_50ms": self.late_50ms,
            "late_100ms": self.late_100ms,
            "late_250ms": self.late_250ms,
            "late_1000ms": self.late_1000ms,
            "max_gap_s": self.max_gap_s,
            "latency_ms": {
                "count": len(lat),
                "min": min(lat) if lat else None,
                "p50": percentile(lat, 50),
                "p95": percentile(lat, 95),
                "p99": percentile(lat, 99),
                "max": max(lat) if lat else None,
                "mean": statistics.fmean(lat) if lat else None,
            },
        }


class SharedStats:
    def __init__(self):
        self.lock = threading.Lock()
        self.probes: Dict[str, ProbeStats] = {}
        self.iperf_runs: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []

    def get_probe(self, key: str) -> ProbeStats:
        with self.lock:
            if key not in self.probes:
                self.probes[key] = ProbeStats()
            return self.probes[key]

    def add_iperf(self, record: Dict[str, Any]) -> None:
        with self.lock:
            self.iperf_runs.append(record)

    def add_event(self, record: Dict[str, Any]) -> None:
        with self.lock:
            self.events.append(record)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "probes": {k: v.summary() for k, v in self.probes.items()},
                "iperf_runs": list(self.iperf_runs),
                "events": list(self.events[-500:]),
            }


def recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < n:
        chunk = sock.recv(n - len(chunks))
        if not chunk:
            raise ConnectionError("socket closed")
        chunks.extend(chunk)
    return bytes(chunks)


class TcpEchoServer(threading.Thread):
    def __init__(self, host: str, port: int, stop_event: threading.Event, logger: JsonlLogger):
        super().__init__(daemon=True)
        self.host = host
        self.port = port
        self.stop_event = stop_event
        self.logger = logger
        self.sock: Optional[socket.socket] = None

    def run(self) -> None:
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind((self.host, self.port))
            self.sock.listen(128)
            self.sock.settimeout(1.0)
            self.logger.write({"type": "server_tcp_echo_listening", "host": self.host, "port": self.port})
            while not self.stop_event.is_set():
                try:
                    conn, addr = self.sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True)
                t.start()
        except Exception as e:
            self.logger.write({"type": "server_tcp_echo_error", "error": repr(e), "traceback": traceback.format_exc()})
        finally:
            try:
                if self.sock:
                    self.sock.close()
            except Exception:
                pass

    def handle_client(self, conn: socket.socket, addr: Tuple[str, int]) -> None:
        conn.settimeout(10.0)
        peer = f"{addr[0]}:{addr[1]}"
        self.logger.write({"type": "server_tcp_client_connected", "peer": peer})
        total = 0
        try:
            while not self.stop_event.is_set():
                data = conn.recv(65536)
                if not data:
                    break
                total += len(data)
                conn.sendall(data)
        except Exception as e:
            self.logger.write({"type": "server_tcp_client_error", "peer": peer, "error": repr(e)})
        finally:
            try:
                conn.close()
            except Exception:
                pass
            self.logger.write({"type": "server_tcp_client_closed", "peer": peer, "bytes_echoed": total})


class UdpEchoServer(threading.Thread):
    def __init__(self, host: str, port: int, stop_event: threading.Event, logger: JsonlLogger):
        super().__init__(daemon=True)
        self.host = host
        self.port = port
        self.stop_event = stop_event
        self.logger = logger
        self.sock: Optional[socket.socket] = None

    def run(self) -> None:
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind((self.host, self.port))
            self.sock.settimeout(1.0)
            self.logger.write({"type": "server_udp_echo_listening", "host": self.host, "port": self.port})
            while not self.stop_event.is_set():
                try:
                    data, addr = self.sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError:
                    break
                try:
                    self.sock.sendto(data, addr)
                except OSError as e:
                    self.logger.write({"type": "server_udp_send_error", "peer": f"{addr[0]}:{addr[1]}", "error": repr(e)})
        except Exception as e:
            self.logger.write({"type": "server_udp_echo_error", "error": repr(e), "traceback": traceback.format_exc()})
        finally:
            try:
                if self.sock:
                    self.sock.close()
            except Exception:
                pass


class IperfServer:
    def __init__(self, iperf3_path: Optional[str], port: int, logger: JsonlLogger):
        self.iperf3_path = iperf3_path
        self.port = port
        self.logger = logger
        self.proc: Optional[subprocess.Popen[str]] = None

    def start(self) -> bool:
        if not self.iperf3_path:
            self.logger.write({"type": "iperf_server_skipped", "reason": "iperf3_not_found"})
            return False
        cmd = [self.iperf3_path, "-s", "-p", str(self.port)]
        try:
            self.proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            self.logger.write({"type": "iperf_server_started", "cmd": cmd, "pid": self.proc.pid})
            t = threading.Thread(target=self._drain_output, daemon=True)
            t.start()
            return True
        except Exception as e:
            self.logger.write({"type": "iperf_server_start_error", "cmd": cmd, "error": repr(e)})
            return False

    def _drain_output(self) -> None:
        if not self.proc or not self.proc.stdout:
            return
        for line in self.proc.stdout:
            self.logger.write({"type": "iperf_server_output", "line": line.rstrip("\n")})

    def stop(self) -> None:
        if not self.proc:
            return
        if self.proc.poll() is None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=5)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
        self.logger.write({"type": "iperf_server_stopped", "returncode": self.proc.poll()})


class UdpProbe(threading.Thread):
    def __init__(
        self,
        server: str,
        port: int,
        interval_s: float,
        timeout_s: float,
        payload_bytes: int,
        stop_event: threading.Event,
        logger: JsonlLogger,
        stats: SharedStats,
    ):
        super().__init__(daemon=True)
        self.server = server
        self.port = port
        self.interval_s = interval_s
        self.timeout_s = timeout_s
        self.payload_bytes = max(payload_bytes, UDP_FRAME.size)
        self.stop_event = stop_event
        self.logger = logger
        self.stats = stats
        self.key = f"udp_probe:{server}:{port}"
        self.seq = 0
        self.pending: Dict[int, int] = {}
        self.last_seq_received = -1

    def run(self) -> None:
        ps = self.stats.get_probe(self.key)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.02)
        target = (self.server, self.port)
        next_send = time.monotonic()
        received_seqs = set()

        try:
            while not self.stop_event.is_set():
                tnow = time.monotonic()
                if tnow >= next_send:
                    self.seq += 1
                    send_ns = mono_ns()
                    payload = UDP_FRAME.pack(UDP_MAGIC, self.seq, send_ns)
                    if self.payload_bytes > len(payload):
                        payload += os.urandom(self.payload_bytes - len(payload))
                    try:
                        sock.sendto(payload, target)
                        ps.sent += 1
                        self.pending[self.seq] = send_ns
                        self.logger.write({
                            "type": "udp_probe_send",
                            "server": self.server,
                            "port": self.port,
                            "seq": self.seq,
                            "payload_bytes": self.payload_bytes,
                        })
                    except Exception as e:
                        ps.send_errors += 1
                        self.logger.write({"type": "udp_probe_send_error", "server": self.server, "error": repr(e)})
                    next_send += self.interval_s
                    if next_send < tnow - self.interval_s:
                        next_send = tnow + self.interval_s

                # Receive any replies available.
                while True:
                    try:
                        data, addr = sock.recvfrom(65535)
                    except socket.timeout:
                        break
                    except Exception as e:
                        ps.recv_errors += 1
                        self.logger.write({"type": "udp_probe_recv_error", "server": self.server, "error": repr(e)})
                        break

                    recv_ns = mono_ns()
                    if len(data) < UDP_FRAME.size:
                        self.logger.write({"type": "udp_probe_bad_packet", "server": self.server, "len": len(data)})
                        continue
                    magic, seq, send_ns = UDP_FRAME.unpack(data[:UDP_FRAME.size])
                    if magic != UDP_MAGIC:
                        self.logger.write({"type": "udp_probe_bad_magic", "server": self.server, "seq": seq})
                        continue

                    if seq in received_seqs:
                        ps.duplicates += 1
                    received_seqs.add(seq)

                    if seq < self.last_seq_received:
                        ps.out_of_order += 1
                    self.last_seq_received = max(self.last_seq_received, seq)

                    ps.received += 1
                    rtt_ms = (recv_ns - send_ns) / 1_000_000.0
                    ps.record_latency(rtt_ms)
                    self.pending.pop(seq, None)

                    event = {
                        "type": "udp_probe_recv",
                        "server": self.server,
                        "port": self.port,
                        "seq": seq,
                        "rtt_ms": rtt_ms,
                        "payload_bytes": len(data),
                    }
                    if rtt_ms >= 100:
                        event["severity"] = "WARN"
                    if rtt_ms >= 250:
                        event["severity"] = "FAIL"
                    self.logger.write(event)

                # Mark old packets as lost.
                now_ns = mono_ns()
                lost_seqs = [seq for seq, ts in self.pending.items() if (now_ns - ts) / 1_000_000_000.0 > self.timeout_s]
                for seq in lost_seqs:
                    ps.lost += 1
                    self.pending.pop(seq, None)
                    self.logger.write({
                        "type": "udp_probe_lost",
                        "server": self.server,
                        "port": self.port,
                        "seq": seq,
                        "timeout_s": self.timeout_s,
                        "severity": "WARN",
                    })

                time.sleep(0.002)
        finally:
            try:
                sock.close()
            except Exception:
                pass
            self.logger.write({"type": "udp_probe_stopped", "server": self.server, "port": self.port})


class TcpHeartbeat(threading.Thread):
    def __init__(
        self,
        server: str,
        port: int,
        interval_s: float,
        timeout_s: float,
        stop_event: threading.Event,
        logger: JsonlLogger,
        stats: SharedStats,
    ):
        super().__init__(daemon=True)
        self.server = server
        self.port = port
        self.interval_s = interval_s
        self.timeout_s = timeout_s
        self.stop_event = stop_event
        self.logger = logger
        self.stats = stats
        self.key = f"tcp_heartbeat:{server}:{port}"
        self.seq = 0

    def connect(self) -> socket.socket:
        sock = socket.create_connection((self.server, self.port), timeout=self.timeout_s)
        sock.settimeout(self.timeout_s)
        return sock

    def run(self) -> None:
        ps = self.stats.get_probe(self.key)
        sock: Optional[socket.socket] = None
        next_send = time.monotonic()

        while not self.stop_event.is_set():
            if sock is None:
                try:
                    sock = self.connect()
                    ps.reconnects += 1
                    self.logger.write({"type": "tcp_heartbeat_connected", "server": self.server, "port": self.port})
                except Exception as e:
                    ps.disconnects += 1
                    self.logger.write({"type": "tcp_heartbeat_connect_error", "server": self.server, "error": repr(e), "severity": "FAIL"})
                    time.sleep(min(5.0, self.timeout_s))
                    continue

            tnow = time.monotonic()
            if tnow < next_send:
                time.sleep(min(0.01, next_send - tnow))
                continue

            self.seq += 1
            send_ns = mono_ns()
            frame = TCP_FRAME.pack(TCP_MAGIC, self.seq, send_ns)
            ps.sent += 1
            try:
                sock.sendall(frame)
                echoed = recv_exact(sock, TCP_FRAME.size)
                recv_ns = mono_ns()
                magic, seq, echoed_send_ns = TCP_FRAME.unpack(echoed)
                if magic != TCP_MAGIC or seq != self.seq or echoed_send_ns != send_ns:
                    ps.recv_errors += 1
                    self.logger.write({
                        "type": "tcp_heartbeat_bad_echo",
                        "server": self.server,
                        "expected_seq": self.seq,
                        "got_seq": seq,
                        "severity": "FAIL",
                    })
                else:
                    ps.received += 1
                    rtt_ms = (recv_ns - send_ns) / 1_000_000.0
                    ps.record_latency(rtt_ms)
                    event = {
                        "type": "tcp_heartbeat_recv",
                        "server": self.server,
                        "port": self.port,
                        "seq": self.seq,
                        "rtt_ms": rtt_ms,
                    }
                    if rtt_ms >= 100:
                        event["severity"] = "WARN"
                    if rtt_ms >= 250:
                        event["severity"] = "FAIL"
                    self.logger.write(event)
            except socket.timeout as e:
                ps.timeouts += 1
                ps.lost += 1
                self.logger.write({
                    "type": "tcp_heartbeat_timeout",
                    "server": self.server,
                    "seq": self.seq,
                    "timeout_s": self.timeout_s,
                    "error": repr(e),
                    "severity": "FAIL",
                })
                try:
                    sock.close()
                except Exception:
                    pass
                sock = None
            except Exception as e:
                ps.disconnects += 1
                ps.lost += 1
                self.logger.write({
                    "type": "tcp_heartbeat_disconnect",
                    "server": self.server,
                    "seq": self.seq,
                    "error": repr(e),
                    "severity": "FAIL",
                })
                try:
                    sock.close()
                except Exception:
                    pass
                sock = None

            next_send += self.interval_s
            if next_send < time.monotonic() - self.interval_s:
                next_send = time.monotonic() + self.interval_s

        try:
            if sock:
                sock.close()
        except Exception:
            pass
        self.logger.write({"type": "tcp_heartbeat_stopped", "server": self.server, "port": self.port})


def run_cmd_capture(cmd: List[str], timeout: Optional[float] = None) -> Dict[str, Any]:
    start = now_epoch()
    try:
        p = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
        return {
            "cmd": cmd,
            "returncode": p.returncode,
            "stdout": p.stdout,
            "stderr": p.stderr,
            "duration_s": now_epoch() - start,
        }
    except Exception as e:
        return {
            "cmd": cmd,
            "error": repr(e),
            "duration_s": now_epoch() - start,
        }


def collect_system_info(outdir: Path, label: str, iface: Optional[str], logger: JsonlLogger) -> None:
    info: Dict[str, Any] = {
        "label": label,
        "timestamp": now_iso(),
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "version": platform.version(),
        "machine": platform.machine(),
        "python": sys.version,
        "hostname": socket.gethostname(),
        "iface": iface,
    }

    commands: List[List[str]] = []
    system = platform.system().lower()

    if system == "linux":
        commands.extend([
            ["ip", "-br", "addr"],
            ["ip", "-s", "link"],
        ])
        if iface:
            commands.append(["ip", "-s", "link", "show", iface])
            if shutil.which("ethtool"):
                commands.append(["ethtool", iface])
                commands.append(["ethtool", "-S", iface])
        if shutil.which("dmesg"):
            commands.append(["dmesg", "--ctime", "--level=err,warn"])
    elif system == "windows":
        if shutil.which("powershell"):
            commands.extend([
                ["powershell", "-NoProfile", "-Command", "Get-NetAdapter | Format-List *"],
                ["powershell", "-NoProfile", "-Command", "Get-NetAdapterStatistics | Format-List *"],
            ])

    results = []
    for cmd in commands:
        results.append(run_cmd_capture(cmd, timeout=20))

    payload = {"info": info, "commands": results}
    path = outdir / f"system_{safe_name(label)}.json"
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.write({"type": "system_info_collected", "label": label, "path": str(path)})


@dataclasses.dataclass
class IperfPlan:
    name: str
    duration_s: int
    args: List[str]
    udp: bool = False
    bandwidth: Optional[str] = None


def collect_bps_dicts(obj: Any, path: str = "") -> List[Tuple[str, Dict[str, Any]]]:
    found: List[Tuple[str, Dict[str, Any]]] = []
    if isinstance(obj, dict):
        if "bits_per_second" in obj:
            found.append((path or "$", obj))
        for k, v in obj.items():
            found.extend(collect_bps_dicts(v, f"{path}.{k}" if path else k))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            found.extend(collect_bps_dicts(v, f"{path}[{i}]"))
    return found


def parse_iperf_json(data: Dict[str, Any]) -> Dict[str, Any]:
    """Parse iperf3 JSON without mixing duplicate aggregate and per-stream records.

    iperf3's JSON contains overlapping sender, receiver, per-stream, and aggregate
    dictionaries. Summing all packet counters double-counts datagrams and can
    understate UDP loss. This parser selects the best receiver-side UDP summary
    and the best aggregate TCP retransmit counter instead.
    """
    summary: Dict[str, Any] = {
        "streams": [],
        "intervals": [],
        "avg_mbps_best_effort": None,
        "min_interval_mbps_best_effort": None,
        "max_interval_mbps_best_effort": None,
        "total_retransmits": 0,
        "tcp_retransmit_source_path": None,
        "udp_lost_packets": 0,
        "udp_packets": 0,
        "udp_loss_pct": None,
        "udp_jitter_ms_max": None,
        "udp_source_path": None,
    }

    end = data.get("end", {})
    end_bps = collect_bps_dicts(end)
    retransmit_candidates: List[Tuple[str, Dict[str, Any]]] = []
    udp_candidates: List[Tuple[str, Dict[str, Any]]] = []

    for path, d in end_bps:
        mbps = d.get("bits_per_second", 0) / 1_000_000.0 if isinstance(d.get("bits_per_second"), (int, float)) else None
        stream = {
            "path": path,
            "mbps": mbps,
            "bytes": d.get("bytes"),
            "retransmits": d.get("retransmits"),
            "lost_packets": d.get("lost_packets"),
            "packets": d.get("packets"),
            "lost_percent": d.get("lost_percent"),
            "jitter_ms": d.get("jitter_ms"),
            "sender": d.get("sender"),
        }
        summary["streams"].append(stream)

        if isinstance(d.get("retransmits"), int):
            retransmit_candidates.append((path, d))

        if (
            isinstance(d.get("packets"), int)
            or isinstance(d.get("lost_packets"), int)
            or isinstance(d.get("lost_percent"), (int, float))
            or isinstance(d.get("jitter_ms"), (int, float))
        ):
            udp_candidates.append((path, d))

    def retransmit_score(item: Tuple[str, Dict[str, Any]]) -> Tuple[int, int]:
        path, d = item
        low = path.lower()
        score = 0
        if "sum_sent" in low:
            score += 100
        if low.endswith("sum") or ".sum" in low:
            score += 60
        if "streams" not in low:
            score += 20
        return score, int(d.get("retransmits", 0))

    if retransmit_candidates:
        rpath, rd = max(retransmit_candidates, key=retransmit_score)
        summary["total_retransmits"] = int(rd.get("retransmits", 0))
        summary["tcp_retransmit_source_path"] = rpath

    def udp_score(item: Tuple[str, Dict[str, Any]]) -> Tuple[int, int]:
        path, d = item
        low = path.lower()
        score = 0
        # The receiver is authoritative for actual delivery/loss.
        if d.get("sender") is False:
            score += 200
        if "sum_received" in low:
            score += 160
        if low.endswith("sum") or ".sum" in low:
            score += 100
        if "streams" not in low:
            score += 30
        if isinstance(d.get("lost_percent"), (int, float)):
            score += 20
        return score, int(d.get("packets", 0) or 0)

    if udp_candidates:
        upath, ud = max(udp_candidates, key=udp_score)
        summary["udp_source_path"] = upath
        summary["udp_lost_packets"] = int(ud.get("lost_packets", 0) or 0)
        summary["udp_packets"] = int(ud.get("packets", 0) or 0)
        if isinstance(ud.get("lost_percent"), (int, float)):
            # Prefer iperf3's receiver-reported value directly.
            summary["udp_loss_pct"] = float(ud["lost_percent"])
        elif summary["udp_packets"]:
            summary["udp_loss_pct"] = summary["udp_lost_packets"] / summary["udp_packets"] * 100.0
        if isinstance(ud.get("jitter_ms"), (int, float)):
            summary["udp_jitter_ms_max"] = float(ud["jitter_ms"])

    stream_mbps = [s["mbps"] for s in summary["streams"] if isinstance(s.get("mbps"), (int, float))]
    if stream_mbps:
        # iperf3 JSON includes both per-stream and aggregate objects. The largest
        # end value is the best aggregate-like throughput for coarse classification.
        summary["avg_mbps_best_effort"] = max(stream_mbps)

    interval_mbps: List[float] = []
    for interval in data.get("intervals", []):
        values = []
        for path, d in collect_bps_dicts(interval):
            bps = d.get("bits_per_second")
            if isinstance(bps, (int, float)):
                values.append(bps / 1_000_000.0)
        if values:
            # Interval JSON likewise contains per-stream and aggregate entries.
            interval_mbps.append(max(values))
    if interval_mbps:
        summary["intervals"] = interval_mbps
        summary["min_interval_mbps_best_effort"] = min(interval_mbps)
        summary["max_interval_mbps_best_effort"] = max(interval_mbps)

    return summary

def bandwidth_to_mbps(value: Optional[str]) -> Optional[float]:
    """Convert simple iperf bandwidth strings like 100M, 500M, 1G to Mbps."""
    if not value:
        return None
    text = value.strip().upper()
    try:
        if text.endswith("K"):
            return float(text[:-1]) / 1000.0
        if text.endswith("M"):
            return float(text[:-1])
        if text.endswith("G"):
            return float(text[:-1]) * 1000.0
        # Bare iperf bandwidth values are bits/sec.
        return float(text) / 1_000_000.0
    except ValueError:
        return None

def classify_iperf(parsed: Dict[str, Any], expected_mbps: float, udp: bool) -> Tuple[str, List[str]]:
    severity = "PASS"
    reasons: List[str] = []

    def warn(reason: str) -> None:
        nonlocal severity
        if severity == "PASS":
            severity = "WARN"
        reasons.append(reason)

    def fail(reason: str) -> None:
        nonlocal severity
        severity = "FAIL"
        reasons.append(reason)

    avg = parsed.get("avg_mbps_best_effort")
    min_interval = parsed.get("min_interval_mbps_best_effort")
    retrans = parsed.get("total_retransmits", 0)

    if expected_mbps > 0 and isinstance(avg, (int, float)):
        if avg < expected_mbps * 0.50:
            fail(f"Average throughput {avg:.1f} Mbps is below 50% of expected {expected_mbps:.1f} Mbps")
        elif avg < expected_mbps * 0.80:
            warn(f"Average throughput {avg:.1f} Mbps is below 80% of expected {expected_mbps:.1f} Mbps")

    if isinstance(avg, (int, float)) and isinstance(min_interval, (int, float)) and avg > 50:
        if min_interval < avg * 0.25:
            fail(f"Severe interval collapse: min {min_interval:.1f} Mbps vs avg {avg:.1f} Mbps")
        elif min_interval < avg * 0.50:
            warn(f"Possible interval collapse: min {min_interval:.1f} Mbps vs avg {avg:.1f} Mbps")

    if udp:
        loss_pct = parsed.get("udp_loss_pct")
        if isinstance(loss_pct, (int, float)):
            if loss_pct > 0.5:
                fail(f"UDP load packet loss {loss_pct:.3f}% > 0.5%")
            elif loss_pct > 0.05:
                warn(f"UDP load packet loss {loss_pct:.3f}% > 0.05%")
        jitter = parsed.get("udp_jitter_ms_max")
        if isinstance(jitter, (int, float)):
            if jitter > 50:
                fail(f"UDP load jitter {jitter:.1f} ms > 50 ms")
            elif jitter > 10:
                warn(f"UDP load jitter {jitter:.1f} ms > 10 ms")
    else:
        if isinstance(retrans, int):
            if retrans > 100:
                fail(f"High TCP retransmits: {retrans}")
            elif retrans > 0:
                warn(f"TCP retransmits observed: {retrans}")

    if not reasons:
        reasons.append("No iperf red flags detected")
    return severity, reasons


def run_iperf_test(
    server: str,
    plan: IperfPlan,
    iperf3_path: str,
    iperf_port: int,
    outdir: Path,
    logger: JsonlLogger,
    stats: SharedStats,
    expected_mbps: float,
) -> Dict[str, Any]:
    timestamp = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    basename = f"iperf_{timestamp}_{safe_name(server)}_{safe_name(plan.name)}"
    json_path = outdir / f"{basename}.json"
    stderr_path = outdir / f"{basename}.stderr.txt"

    cmd = [iperf3_path, "-c", server, "-p", str(iperf_port), "-J", "-t", str(plan.duration_s)]
    cmd.extend(plan.args)

    logger.write({"type": "iperf_start", "server": server, "plan": dataclasses.asdict(plan), "cmd": cmd})
    start = now_epoch()
    record: Dict[str, Any] = {
        "type": "iperf_result",
        "server": server,
        "test_name": plan.name,
        "cmd": cmd,
        "start_ts": start,
        "json_path": str(json_path),
        "stderr_path": str(stderr_path),
        "udp": plan.udp,
    }

    try:
        p = subprocess.run(
            cmd,
            text=True,
            capture_output=True,
            timeout=plan.duration_s + 30,
        )
        record["returncode"] = p.returncode
        record["duration_s"] = now_epoch() - start
        stderr_path.write_text(p.stderr or "", encoding="utf-8", errors="replace")
        if p.stdout:
            json_path.write_text(p.stdout, encoding="utf-8", errors="replace")

        if p.returncode != 0:
            record["severity"] = "FAIL"
            record["classification_reasons"] = [f"iperf3 returned {p.returncode}", (p.stderr or "").strip()[:500]]
        else:
            try:
                data = json.loads(p.stdout)
                parsed = parse_iperf_json(data)
                expected_for_this_test = expected_mbps
                if plan.udp:
                    # UDP load tests intentionally target configured rates such as 100M or 500M.
                    # Do not compare a 100M UDP test against a 900M gigabit expectation.
                    expected_for_this_test = bandwidth_to_mbps(plan.bandwidth) or expected_mbps
                severity, reasons = classify_iperf(parsed, expected_mbps=expected_for_this_test, udp=plan.udp)
                record["parsed"] = parsed
                record["severity"] = severity
                record["classification_reasons"] = reasons
            except Exception as e:
                record["severity"] = "WARN"
                record["classification_reasons"] = [f"Could not parse iperf JSON: {repr(e)}"]
    except subprocess.TimeoutExpired as e:
        record["duration_s"] = now_epoch() - start
        record["severity"] = "FAIL"
        record["classification_reasons"] = [f"iperf3 timed out after {plan.duration_s + 30}s"]
        if e.stdout:
            json_path.write_text(str(e.stdout), encoding="utf-8", errors="replace")
        if e.stderr:
            stderr_path.write_text(str(e.stderr), encoding="utf-8", errors="replace")
    except Exception as e:
        record["duration_s"] = now_epoch() - start
        record["severity"] = "FAIL"
        record["classification_reasons"] = [f"iperf3 run error: {repr(e)}"]

    logger.write(record)
    stats.add_iperf(record)
    return record


def sleep_interruptible(seconds: float, stop_event: threading.Event, logger: JsonlLogger, label: str) -> None:
    end = time.monotonic() + seconds
    while not stop_event.is_set() and time.monotonic() < end:
        remaining = end - time.monotonic()
        time.sleep(min(1.0, max(0.0, remaining)))
    logger.write({"type": "sleep_step_done", "label": label, "requested_s": seconds})


def build_profile(profile: str, step_seconds: int) -> Tuple[bool, List[Tuple[str, Optional[IperfPlan]]]]:
    """
    Returns (repeat_forever, steps)
    A step with plan=None is idle.
    """
    profile = profile.lower()
    if profile == "quick":
        return False, [
            ("idle_baseline", None),
            ("tcp_forward", IperfPlan("tcp_forward", 120, [])),
            ("tcp_reverse", IperfPlan("tcp_reverse", 120, ["-R"])),
            ("tcp_bidir", IperfPlan("tcp_bidir", 120, ["--bidir"])),
            ("tcp_parallel4", IperfPlan("tcp_parallel4", 120, ["-P", "4"])),
            ("udp_100m", IperfPlan("udp_100m", 120, ["-u", "-b", "100M"], udp=True, bandwidth="100M")),
            ("udp_500m", IperfPlan("udp_500m", 120, ["-u", "-b", "500M"], udp=True, bandwidth="500M")),
        ]
    if profile == "soak":
        d = step_seconds
        return False, [
            ("idle_baseline", None),
            ("tcp_forward", IperfPlan("tcp_forward", d, [])),
            ("tcp_reverse", IperfPlan("tcp_reverse", d, ["-R"])),
            ("tcp_bidir", IperfPlan("tcp_bidir", d, ["--bidir"])),
            ("tcp_parallel4", IperfPlan("tcp_parallel4", d, ["-P", "4"])),
            ("udp_50m", IperfPlan("udp_50m", d, ["-u", "-b", "50M"], udp=True, bandwidth="50M")),
            ("udp_100m", IperfPlan("udp_100m", d, ["-u", "-b", "100M"], udp=True, bandwidth="100M")),
            ("udp_300m", IperfPlan("udp_300m", d, ["-u", "-b", "300M"], udp=True, bandwidth="300M")),
        ]
    if profile == "stress":
        d = step_seconds
        return True, [
            ("idle_baseline", None),
            ("tcp_forward", IperfPlan("tcp_forward", d, [])),
            ("tcp_reverse", IperfPlan("tcp_reverse", d, ["-R"])),
            ("tcp_bidir", IperfPlan("tcp_bidir", d, ["--bidir"])),
            ("tcp_parallel4", IperfPlan("tcp_parallel4", d, ["-P", "4"])),
            ("udp_50m", IperfPlan("udp_50m", d, ["-u", "-b", "50M"], udp=True, bandwidth="50M")),
            ("udp_100m", IperfPlan("udp_100m", d, ["-u", "-b", "100M"], udp=True, bandwidth="100M")),
            ("udp_300m", IperfPlan("udp_300m", d, ["-u", "-b", "300M"], udp=True, bandwidth="300M")),
            ("udp_500m", IperfPlan("udp_500m", d, ["-u", "-b", "500M"], udp=True, bandwidth="500M")),
        ]
    raise ValueError(f"Unknown profile: {profile}")


def classify_probe(name: str, s: Dict[str, Any]) -> Tuple[str, List[str]]:
    severity = "PASS"
    reasons: List[str] = []

    def warn(reason: str) -> None:
        nonlocal severity
        if severity == "PASS":
            severity = "WARN"
        reasons.append(reason)

    def fail(reason: str) -> None:
        nonlocal severity
        severity = "FAIL"
        reasons.append(reason)

    loss_pct = s.get("loss_pct", 0.0)
    lat = s.get("latency_ms", {})
    p99 = lat.get("p99")
    max_lat = lat.get("max")

    if s.get("disconnects", 0) > 0:
        fail(f"{s.get('disconnects')} disconnect(s)")
    if s.get("timeouts", 0) > 0:
        fail(f"{s.get('timeouts')} timeout(s)")
    if s.get("send_errors", 0) > 0 or s.get("recv_errors", 0) > 0:
        fail(f"socket errors send={s.get('send_errors', 0)} recv={s.get('recv_errors', 0)}")

    if isinstance(loss_pct, (int, float)):
        if loss_pct > 0.10:
            fail(f"Probe loss {loss_pct:.4f}% > 0.10%")
        elif loss_pct > 0:
            warn(f"Probe loss observed: {loss_pct:.4f}%")

    if isinstance(p99, (int, float)):
        if p99 > 250:
            fail(f"p99 latency {p99:.2f} ms > 250 ms")
        elif p99 > 50:
            warn(f"p99 latency {p99:.2f} ms > 50 ms")

    if isinstance(max_lat, (int, float)):
        if max_lat > 1000:
            fail(f"max latency {max_lat:.2f} ms > 1000 ms")
        elif max_lat > 250:
            warn(f"max latency {max_lat:.2f} ms > 250 ms")

    if s.get("late_1000ms", 0) > 0:
        fail(f"{s.get('late_1000ms')} sample(s) >= 1000 ms")
    elif s.get("late_250ms", 0) > 0:
        warn(f"{s.get('late_250ms')} sample(s) >= 250 ms")
    elif s.get("late_100ms", 0) > 0:
        warn(f"{s.get('late_100ms')} sample(s) >= 100 ms")

    if not reasons:
        reasons.append("No probe red flags detected")
    return severity, reasons


def overall_classification(snapshot: Dict[str, Any]) -> Dict[str, Any]:
    severities = {"PASS": 0, "WARN": 1, "FAIL": 2}
    overall = "PASS"
    probe_classes = {}
    iperf_classes = []

    for name, s in snapshot.get("probes", {}).items():
        sev, reasons = classify_probe(name, s)
        probe_classes[name] = {"severity": sev, "reasons": reasons}
        if severities[sev] > severities[overall]:
            overall = sev

    for r in snapshot.get("iperf_runs", []):
        sev = r.get("severity", "WARN")
        iperf_classes.append({
            "server": r.get("server"),
            "test_name": r.get("test_name"),
            "severity": sev,
            "reasons": r.get("classification_reasons", []),
        })
        if severities.get(sev, 1) > severities[overall]:
            overall = sev

    return {
        "overall": overall,
        "probe_classes": probe_classes,
        "iperf_classes": iperf_classes,
    }


def print_summary(summary: Dict[str, Any]) -> None:
    classification = summary["classification"]
    snapshot = summary["stats"]

    print()
    print("=" * 78)
    print(f"NETSTRESS SUMMARY - {classification['overall']}")
    print("=" * 78)
    print(f"Started:  {summary.get('start_iso')}")
    print(f"Ended:    {summary.get('end_iso')}")
    print(f"Out dir:  {summary.get('outdir')}")
    print()

    print("Probe results:")
    if not snapshot.get("probes"):
        print("  No probe data.")
    for name, s in snapshot.get("probes", {}).items():
        cls = classification["probe_classes"].get(name, {})
        sev = cls.get("severity", "UNKNOWN")
        lat = s.get("latency_ms", {})
        print(f"  [{sev}] {name}")
        print(f"    sent={s.get('sent')} recv={s.get('received')} lost={s.get('lost')} loss={s.get('loss_pct'):.4f}%")
        print(
            "    latency_ms: "
            f"p50={fmt_num(lat.get('p50'))} "
            f"p95={fmt_num(lat.get('p95'))} "
            f"p99={fmt_num(lat.get('p99'))} "
            f"max={fmt_num(lat.get('max'))}"
        )
        print(
            f"    timeouts={s.get('timeouts')} disconnects={s.get('disconnects')} "
            f"late>=100ms={s.get('late_100ms')} late>=250ms={s.get('late_250ms')} late>=1000ms={s.get('late_1000ms')}"
        )
        for reason in cls.get("reasons", []):
            print(f"    - {reason}")
        print()

    print("iperf3 results:")
    if not snapshot.get("iperf_runs"):
        print("  No iperf3 runs recorded.")
    for r in snapshot.get("iperf_runs", []):
        sev = r.get("severity", "UNKNOWN")
        parsed = r.get("parsed", {})
        print(f"  [{sev}] {r.get('server')} {r.get('test_name')}")
        print(f"    returncode={r.get('returncode')} duration_s={fmt_num(r.get('duration_s'))}")
        if parsed:
            print(
                "    throughput_mbps_best_effort: "
                f"avg={fmt_num(parsed.get('avg_mbps_best_effort'))} "
                f"min_interval={fmt_num(parsed.get('min_interval_mbps_best_effort'))} "
                f"max_interval={fmt_num(parsed.get('max_interval_mbps_best_effort'))}"
            )
            if parsed.get("total_retransmits") is not None:
                print(f"    tcp_retransmits={parsed.get('total_retransmits')}")
            if parsed.get("udp_loss_pct") is not None:
                print(
                    f"    udp_loss={fmt_num(parsed.get('udp_loss_pct'))}% "
                    f"udp_jitter_max_ms={fmt_num(parsed.get('udp_jitter_ms_max'))}"
                )
        for reason in r.get("classification_reasons", []):
            if reason:
                print(f"    - {reason}")
        print()

    print("Raw files:")
    print(f"  events.jsonl:       {summary.get('events_path')}")
    print(f"  summary.json:       {summary.get('summary_path')}")
    print(f"  iperf JSON files:   {summary.get('outdir')}")
    print("=" * 78)


def fmt_num(value: Any) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)



def print_live_status_line(stats: SharedStats, current_step: Dict[str, Any], start_ts: float) -> None:
    """Print a compact one-line live status update."""
    snap = stats.snapshot()
    elapsed = int(now_epoch() - start_ts)
    step = current_step.get("name", "starting")
    pieces = [f"[live +{elapsed}s step={step}]"]

    for name, s in snap.get("probes", {}).items():
        lat = s.get("latency_ms", {})
        short = name
        short = short.replace("udp_probe:", "udp:")
        short = short.replace("tcp_heartbeat:", "tcp:")
        pieces.append(
            f"{short} sent={s.get('sent')} recv={s.get('received')} "
            f"lost={s.get('lost')} p99={fmt_num(lat.get('p99'))}ms max={fmt_num(lat.get('max'))}ms"
        )

    iperfs = snap.get("iperf_runs", [])
    if iperfs:
        last = iperfs[-1]
        parsed = last.get("parsed", {})
        pieces.append(
            f"last_iperf={last.get('test_name')}:{last.get('severity')} "
            f"avg={fmt_num(parsed.get('avg_mbps_best_effort'))}Mbps"
        )

    print(" | ".join(pieces), flush=True)


class LiveStatusThread(threading.Thread):
    def __init__(
        self,
        stats: SharedStats,
        current_step: Dict[str, Any],
        start_ts: float,
        interval_s: float,
        stop_event: threading.Event,
    ):
        super().__init__(daemon=True)
        self.stats = stats
        self.current_step = current_step
        self.start_ts = start_ts
        self.interval_s = max(1.0, interval_s)
        self.stop_event = stop_event

    def run(self) -> None:
        while not self.stop_event.is_set():
            time.sleep(self.interval_s)
            if self.stop_event.is_set():
                break
            print_live_status_line(self.stats, self.current_step, self.start_ts)

def client_main(args: argparse.Namespace) -> int:
    start_iso = now_iso()
    start_ts = now_epoch()

    outdir = Path(args.outdir).expanduser().resolve()
    run_name = args.run_name or f"netstress-{_dt.datetime.now().strftime('%Y%m%d-%H%M%S')}"
    outdir = outdir / safe_name(run_name)
    outdir.mkdir(parents=True, exist_ok=True)

    logger = JsonlLogger(outdir / "events.jsonl")
    stats = SharedStats()
    stop_event = threading.Event()
    current_step: Dict[str, Any] = {"name": "starting"}

    servers = args.servers
    iperf3_path = args.iperf3 or shutil.which("iperf3")

    config = {
        "version": VERSION,
        "mode": "client",
        "profile": args.profile,
        "servers": servers,
        "iperf3_path": iperf3_path,
        "tcp_echo_port": args.tcp_echo_port,
        "udp_echo_port": args.udp_echo_port,
        "iperf_port": args.iperf_port,
        "udp_probe_pps": args.udp_probe_pps,
        "tcp_heartbeat_interval_ms": args.tcp_heartbeat_interval_ms,
        "probe_timeout_ms": args.probe_timeout_ms,
        "udp_payload_bytes": args.udp_payload_bytes,
        "expected_mbps": args.expected_mbps,
        "step_seconds": args.step_seconds,
        "iface": args.iface,
        "start_iso": start_iso,
    }
    (outdir / "config.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
    logger.write({"type": "client_start", "config": config})

    if not iperf3_path and not args.no_iperf:
        print("WARNING: iperf3 not found. Throughput/load tests will be skipped. Python probes will still run.", file=sys.stderr)
        logger.write({"type": "warning", "message": "iperf3 not found; load tests skipped unless --no-iperf was intentional"})

    live_thread = None
    if args.verbose:
        live_thread = LiveStatusThread(
            stats=stats,
            current_step=current_step,
            start_ts=start_ts,
            interval_s=args.status_interval,
            stop_event=stop_event,
        )
        live_thread.start()
        print(f"Verbose live status enabled; interval={args.status_interval}s", flush=True)

    collect_system_info(outdir, "before", args.iface, logger)

    # Start probe threads.
    probe_threads: List[threading.Thread] = []
    udp_interval_s = 1.0 / max(0.1, args.udp_probe_pps)
    tcp_interval_s = args.tcp_heartbeat_interval_ms / 1000.0
    timeout_s = args.probe_timeout_ms / 1000.0

    if not args.no_udp_probe:
        for server in servers:
            t = UdpProbe(
                server=server,
                port=args.udp_echo_port,
                interval_s=udp_interval_s,
                timeout_s=timeout_s,
                payload_bytes=args.udp_payload_bytes,
                stop_event=stop_event,
                logger=logger,
                stats=stats,
            )
            t.start()
            probe_threads.append(t)

    if not args.no_tcp_probe:
        for server in servers:
            t = TcpHeartbeat(
                server=server,
                port=args.tcp_echo_port,
                interval_s=tcp_interval_s,
                timeout_s=timeout_s,
                stop_event=stop_event,
                logger=logger,
                stats=stats,
            )
            t.start()
            probe_threads.append(t)

    repeat_forever, steps = build_profile(args.profile, args.step_seconds)

    def handle_signal(signum: int, frame: Any) -> None:
        logger.write({"type": "signal_received", "signal": signum})
        stop_event.set()

    old_sigint = signal.getsignal(signal.SIGINT)
    old_sigterm = signal.getsignal(signal.SIGTERM)
    try:
        signal.signal(signal.SIGINT, handle_signal)
        signal.signal(signal.SIGTERM, handle_signal)
    except Exception:
        pass

    try:
        cycle = 0
        while not stop_event.is_set():
            cycle += 1
            logger.write({"type": "profile_cycle_start", "cycle": cycle, "profile": args.profile})
            print(f"[{now_iso()}] Starting profile cycle {cycle} ({args.profile})")

            for step_name, plan in steps:
                if stop_event.is_set():
                    break

                # Quick profile has a hard-coded 60s idle, soak/stress use step_seconds.
                idle_duration = 60 if args.profile == "quick" else args.step_seconds
                current_step["name"] = step_name
                logger.write({"type": "step_start", "cycle": cycle, "step": step_name})
                print(f"[{now_iso()}] Step: {step_name}", flush=True)

                if plan is None:
                    sleep_interruptible(idle_duration, stop_event, logger, step_name)
                else:
                    if args.no_iperf or not iperf3_path:
                        logger.write({"type": "iperf_step_skipped", "step": step_name, "reason": "iperf_disabled_or_missing"})
                        sleep_interruptible(plan.duration_s, stop_event, logger, step_name + "_probe_only")
                    else:
                        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(servers))) as executor:
                            futures = [
                                executor.submit(
                                    run_iperf_test,
                                    server,
                                    plan,
                                    iperf3_path,
                                    args.iperf_port,
                                    outdir,
                                    logger,
                                    stats,
                                    args.expected_mbps,
                                )
                                for server in servers
                            ]
                            while futures and not stop_event.is_set():
                                done, not_done = concurrent.futures.wait(futures, timeout=1, return_when=concurrent.futures.FIRST_COMPLETED)
                                futures = list(not_done)
                            if stop_event.is_set():
                                logger.write({"type": "stop_during_iperf_step", "step": step_name})
                                # subprocess.run cannot be cancelled here directly; threads will end when iperf duration ends.
                                # This is acceptable for a simple v1. Use shorter step_seconds if you need fast Ctrl+C.
                                for f in futures:
                                    try:
                                        f.result(timeout=0)
                                    except Exception:
                                        pass

                logger.write({"type": "step_end", "cycle": cycle, "step": step_name})

            logger.write({"type": "profile_cycle_end", "cycle": cycle, "profile": args.profile})
            if not repeat_forever:
                break

    finally:
        stop_event.set()
        for t in probe_threads:
            t.join(timeout=3)
        if live_thread:
            live_thread.join(timeout=2)

        collect_system_info(outdir, "after", args.iface, logger)

        snapshot = stats.snapshot()
        classification = overall_classification(snapshot)
        summary_path = outdir / "summary.json"
        summary = {
            "version": VERSION,
            "start_iso": start_iso,
            "end_iso": now_iso(),
            "duration_s": now_epoch() - start_ts,
            "outdir": str(outdir),
            "events_path": str(outdir / "events.jsonl"),
            "summary_path": str(summary_path),
            "config": config,
            "stats": snapshot,
            "classification": classification,
        }
        summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
        logger.write({"type": "client_end", "summary_path": str(summary_path), "overall": classification["overall"]})
        logger.close()

        try:
            signal.signal(signal.SIGINT, old_sigint)
            signal.signal(signal.SIGTERM, old_sigterm)
        except Exception:
            pass

        print_summary(summary)

    return 2 if classification["overall"] == "FAIL" else (1 if classification["overall"] == "WARN" else 0)


def server_main(args: argparse.Namespace) -> int:
    outdir = Path(args.outdir).expanduser().resolve()
    run_name = args.run_name or f"netstress-server-{_dt.datetime.now().strftime('%Y%m%d-%H%M%S')}"
    outdir = outdir / safe_name(run_name)
    outdir.mkdir(parents=True, exist_ok=True)

    logger = JsonlLogger(outdir / "server-events.jsonl")
    stop_event = threading.Event()
    iperf3_path = args.iperf3 or shutil.which("iperf3")

    config = {
        "version": VERSION,
        "mode": "server",
        "host": args.host,
        "tcp_echo_port": args.tcp_echo_port,
        "udp_echo_port": args.udp_echo_port,
        "iperf_port": args.iperf_port,
        "iperf3_path": iperf3_path,
        "no_iperf": args.no_iperf,
        "start_iso": now_iso(),
    }
    (outdir / "server-config.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
    logger.write({"type": "server_start", "config": config})

    tcp_server = TcpEchoServer(args.host, args.tcp_echo_port, stop_event, logger)
    udp_server = UdpEchoServer(args.host, args.udp_echo_port, stop_event, logger)
    tcp_server.start()
    udp_server.start()

    iperf_server = None
    if not args.no_iperf:
        iperf_server = IperfServer(iperf3_path, args.iperf_port, logger)
        iperf_server.start()

    def handle_signal(signum: int, frame: Any) -> None:
        logger.write({"type": "signal_received", "signal": signum})
        stop_event.set()

    try:
        signal.signal(signal.SIGINT, handle_signal)
        signal.signal(signal.SIGTERM, handle_signal)
    except Exception:
        pass

    print(f"Netstress server listening on {args.host}")
    print(f"  TCP echo: {args.tcp_echo_port}")
    print(f"  UDP echo: {args.udp_echo_port}")
    print(f"  iperf3:   {args.iperf_port} {'enabled' if not args.no_iperf and iperf3_path else 'disabled/missing'}")
    print(f"  logs:     {outdir}")
    print("Stop with Ctrl+C.")

    try:
        while not stop_event.is_set():
            time.sleep(1)
    finally:
        stop_event.set()
        if iperf_server:
            iperf_server.stop()
        tcp_server.join(timeout=3)
        udp_server.join(timeout=3)
        logger.write({"type": "server_end", "end_iso": now_iso()})
        logger.close()
        print(f"Server stopped. Logs: {outdir}")

    return 0


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Network stress/probe harness using Python probes plus optional iperf3 load.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"netstress.py {VERSION}")

    sub = parser.add_subparsers(dest="mode", required=True)

    server = sub.add_parser("server", help="Run TCP/UDP echo servers and optional iperf3 server.")
    server.add_argument("--host", default="0.0.0.0", help="Bind address.")
    server.add_argument("--tcp-echo-port", type=int, default=DEFAULT_TCP_ECHO_PORT)
    server.add_argument("--udp-echo-port", type=int, default=DEFAULT_UDP_ECHO_PORT)
    server.add_argument("--iperf-port", type=int, default=DEFAULT_IPERF_PORT)
    server.add_argument("--iperf3", default=None, help="Path to iperf3/iperf3.exe.")
    server.add_argument("--no-iperf", action="store_true", help="Do not start iperf3 server.")
    server.add_argument("--outdir", default="netstress-results")
    server.add_argument("--run-name", default=None)
    server.set_defaults(func=server_main)

    client = sub.add_parser("client", help="Run probes and profile-driven stress tests against one or more servers.")
    client.add_argument("--servers", type=split_servers, required=True, help="Comma-separated server IPs/hostnames.")
    client.add_argument("--profile", choices=["quick", "soak", "stress"], default="quick")
    client.add_argument("--step-seconds", type=int, default=900, help="Step duration for soak/stress profiles.")
    client.add_argument("--tcp-echo-port", type=int, default=DEFAULT_TCP_ECHO_PORT)
    client.add_argument("--udp-echo-port", type=int, default=DEFAULT_UDP_ECHO_PORT)
    client.add_argument("--iperf-port", type=int, default=DEFAULT_IPERF_PORT)
    client.add_argument("--iperf3", default=None, help="Path to iperf3/iperf3.exe.")
    client.add_argument("--no-iperf", action="store_true", help="Skip iperf3 throughput/load tests.")
    client.add_argument("--no-udp-probe", action="store_true")
    client.add_argument("--no-tcp-probe", action="store_true")
    client.add_argument("--udp-probe-pps", type=float, default=10.0, help="UDP probe packets per second per server.")
    client.add_argument("--tcp-heartbeat-interval-ms", type=float, default=100.0, help="TCP heartbeat interval per server.")
    client.add_argument("--probe-timeout-ms", type=float, default=1000.0, help="Timeout for probe packets/heartbeats.")
    client.add_argument("--udp-payload-bytes", type=int, default=64, help="UDP probe payload size.")
    client.add_argument("--expected-mbps", type=float, default=900.0, help="Expected TCP throughput for classification. Use 0 to disable throughput threshold.")
    client.add_argument("--iface", default=None, help="Interface name for optional OS counter collection, e.g. eth0.")
    client.add_argument("--outdir", default="netstress-results")
    client.add_argument("--run-name", default=None)
    client.add_argument("-v", "--verbose", action="store_true", help="Print live probe/status summaries while the test runs.")
    client.add_argument("--status-interval", type=float, default=5.0, help="Seconds between verbose live status updates.")
    client.set_defaults(func=client_main)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = make_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        return 130
    except Exception as e:
        print(f"Fatal error: {e}", file=sys.stderr)
        traceback.print_exc()
        return 99


if __name__ == "__main__":
    raise SystemExit(main())
