# -*- coding: utf-8 -*-
"""
Radio Proxy - shared helpers.
Copyright (c) 2026 Durosity. MIT License.
"""

import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta
from urllib.parse import urljoin

import requests

USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
              "(KHTML, like Gecko) Version/18.0 Safari/605.1.15")

ICY_METAINT = 16000


# --------------------------------------------------------------------------------------
# Small utilities
# --------------------------------------------------------------------------------------

def slugify(text, max_len=40):
    slug = re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")
    return (slug[:max_len].rstrip("-")) or "station"


def start_of_today():
    now = datetime.now()
    return datetime(now.year, now.month, now.day).timestamp()


def start_of_week():
    today = datetime.now().date()
    monday = today - timedelta(days=today.weekday())
    return datetime(monday.year, monday.month, monday.day).timestamp()


def local_string(ts):
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else ""


# --------------------------------------------------------------------------------------
# Output writers
# --------------------------------------------------------------------------------------

class PlainWriter:
    def __init__(self, wfile):
        self.wfile = wfile

    def write(self, data):
        self.wfile.write(data)


class IcyWriter:
    """Interleaves ICY metadata blocks into the outgoing audio."""

    def __init__(self, wfile, metaint, title_func):
        self.wfile = wfile
        self.metaint = metaint
        self.title_func = title_func
        self.remaining = metaint
        self.last_title = None

    def _meta_block(self):
        title = self.title_func() or ""
        if title == self.last_title:
            return b"\x00"
        self.last_title = title
        safe = title.replace("'", "\u2019")
        payload = "StreamTitle='{}';".format(safe).encode("utf-8")[:255 * 16]
        blocks = (len(payload) + 15) // 16
        return bytes([blocks]) + payload.ljust(blocks * 16, b"\x00")

    def write(self, data):
        view = memoryview(data)
        while len(view):
            n = min(len(view), self.remaining)
            self.wfile.write(view[:n])
            view = view[n:]
            self.remaining -= n
            if self.remaining == 0:
                self.wfile.write(self._meta_block())
                self.remaining = self.metaint


# --------------------------------------------------------------------------------------
# Audio sources
# --------------------------------------------------------------------------------------

class StreamError(Exception):
    """Raised when an upstream source fails; the proxy reconnects."""


_ICY_FIELD_RE = re.compile(r"(\w+)='(.*?)';(?=\s*\w+='|\s*$)", re.S)


def parse_icy_metadata(text):
    """'StreamTitle='A - B';StreamUrl='...';' -> {'StreamTitle': 'A - B', 'StreamUrl': '...'}"""
    return {k: v for k, v in _ICY_FIELD_RE.findall(text or "")}


def icy_source(url, headers, stop, on_meta=None):
    """Yield audio chunks from an Icecast/Shoutcast-style stream.

    When on_meta is given, in-stream (ICY) metadata is requested from the server,
    stripped out of the audio, and on_meta(text) is called at the exact point in
    the stream where it appeared, so titles stay in sync with the music.
    """
    req_headers = dict(headers)
    if on_meta:
        req_headers["Icy-MetaData"] = "1"
    try:
        resp = requests.get(url, stream=True, timeout=(10, 30), headers=req_headers)
    except requests.RequestException as exc:
        raise StreamError("connection failed: {}".format(exc))
    if resp.status_code != 200:
        resp.close()
        raise StreamError("HTTP {}".format(resp.status_code))
    try:
        metaint = int(resp.headers.get("icy-metaint") or 0) if on_meta else 0
    except ValueError:
        metaint = 0
    try:
        if not metaint:
            for chunk in resp.iter_content(chunk_size=4096):
                if stop():
                    return
                if chunk:
                    yield chunk
            return
        remaining, state, meta_len, meta = metaint, "audio", 0, b""
        for chunk in resp.iter_content(chunk_size=4096):
            if stop():
                return
            data = chunk
            while data:
                if state == "audio":
                    n = min(remaining, len(data))
                    if n:
                        yield data[:n]
                    data, remaining = data[n:], remaining - n
                    if remaining == 0:
                        state = "length"
                elif state == "length":
                    meta_len, data = data[0] * 16, data[1:]
                    if meta_len:
                        state, meta = "meta", b""
                    else:
                        state, remaining = "audio", metaint
                else:
                    need = meta_len - len(meta)
                    meta, data = meta + data[:need], data[need:]
                    if len(meta) == meta_len:
                        try:
                            on_meta(meta.rstrip(b"\x00").decode("utf-8", errors="replace"))
                        except Exception:
                            pass
                        state, remaining = "audio", metaint
    except requests.RequestException as exc:
        raise StreamError("stream error: {}".format(exc))
    finally:
        resp.close()


# --------------------------------------------------------------------------------------
# Minimal MessagePack decoder (Global's in-stream track_info)
# --------------------------------------------------------------------------------------

import struct as _mp_struct

_MP_FIXED = {0xcc: ">B", 0xcd: ">H", 0xce: ">I", 0xcf: ">Q", 0xd0: ">b", 0xd1: ">h",
             0xd2: ">i", 0xd3: ">q", 0xca: ">f", 0xcb: ">d"}


def msgpack_unpack(b, i=0):
    t = b[i]
    if t <= 0x7f:
        return t, i + 1
    if 0x80 <= t <= 0x8f:
        return _mp_map(b, i + 1, t & 0x0f)
    if 0x90 <= t <= 0x9f:
        return _mp_array(b, i + 1, t & 0x0f)
    if 0xa0 <= t <= 0xbf:
        n = t & 0x1f
        return b[i + 1:i + 1 + n].decode("utf-8", "replace"), i + 1 + n
    if t >= 0xe0:
        return t - 0x100, i + 1
    if t in (0xc0, 0xc2, 0xc3):
        return {0xc0: None, 0xc2: False, 0xc3: True}[t], i + 1
    if t in _MP_FIXED:
        n = _mp_struct.calcsize(_MP_FIXED[t])
        return _mp_struct.unpack(_MP_FIXED[t], b[i + 1:i + 1 + n])[0], i + 1 + n
    if t == 0xd9:
        n = b[i + 1]
        return b[i + 2:i + 2 + n].decode("utf-8", "replace"), i + 2 + n
    if t == 0xda:
        n = _mp_struct.unpack(">H", b[i + 1:i + 3])[0]
        return b[i + 3:i + 3 + n].decode("utf-8", "replace"), i + 3 + n
    if t == 0xdc:
        return _mp_array(b, i + 3, _mp_struct.unpack(">H", b[i + 1:i + 3])[0])
    if t == 0xde:
        return _mp_map(b, i + 3, _mp_struct.unpack(">H", b[i + 1:i + 3])[0])
    raise ValueError("unsupported MessagePack type 0x{:02x}".format(t))


def _mp_array(b, i, n):
    out = []
    for _ in range(n):
        v, i = msgpack_unpack(b, i)
        out.append(v)
    return out, i


def _mp_map(b, i, n):
    out = {}
    for _ in range(n):
        k, i = msgpack_unpack(b, i)
        v, i = msgpack_unpack(b, i)
        out[k] = v
    return out, i


def _ts_payload(pkt):
    afc = (pkt[3] >> 4) & 3
    if not afc & 1:
        return None
    off = 4
    if afc & 2:
        off += 1 + pkt[4]
    return pkt[off:] if off < 188 else None


class TSAudioDemuxer:
    """Extracts the elementary audio stream (ADTS AAC or MP3) from MPEG-TS segments."""

    AUDIO_TYPES = (0x0F, 0x03, 0x04)

    def __init__(self):
        self.pmt_pid = None
        self.audio_pid = None
        self.stream_type = None

    def _parse_pat(self, payload):
        sec = payload[1 + payload[0]:]
        length = ((sec[1] & 0x0F) << 8) | sec[2]
        j, end = 8, 3 + length - 4
        while j + 4 <= end:
            program = (sec[j] << 8) | sec[j + 1]
            pid = ((sec[j + 2] & 0x1F) << 8) | sec[j + 3]
            if program != 0:
                self.pmt_pid = pid
                return
            j += 4

    def _parse_pmt(self, payload):
        sec = payload[1 + payload[0]:]
        length = ((sec[1] & 0x0F) << 8) | sec[2]
        info_len = ((sec[10] & 0x0F) << 8) | sec[11]
        j, end = 12 + info_len, 3 + length - 4
        while j + 5 <= end:
            stype = sec[j]
            pid = ((sec[j + 1] & 0x1F) << 8) | sec[j + 2]
            es_len = ((sec[j + 3] & 0x0F) << 8) | sec[j + 4]
            if stype in self.AUDIO_TYPES:
                self.audio_pid, self.stream_type = pid, stype
                return
            j += 5 + es_len

    def feed(self, data):
        out = bytearray()
        for i in range(0, len(data) - 187, 188):
            pkt = data[i:i + 188]
            if pkt[0] != 0x47:
                continue
            pid = ((pkt[1] & 0x1F) << 8) | pkt[2]
            pusi = bool(pkt[1] & 0x40)
            payload = _ts_payload(pkt)
            if payload is None:
                continue
            try:
                if pid == 0 and pusi:
                    self._parse_pat(payload)
                elif pid == self.pmt_pid and pusi:
                    self._parse_pmt(payload)
                elif pid == self.audio_pid:
                    if pusi and payload[:3] == b"\x00\x00\x01":
                        payload = payload[9 + payload[8]:]
                    out += payload
            except IndexError:
                continue
        return bytes(out)

    @property
    def content_type(self):
        return "audio/mpeg" if self.stream_type in (0x03, 0x04) else "audio/aac"


def hls_source(url, headers, stop, start_segments=3):
    """Follow a live HLS playlist and yield continuous audio extracted from its segments."""
    session = requests.Session()
    session.headers.update(headers)
    demux = TSAudioDemuxer()
    media_url = url
    last_seq = None
    idle_polls = 0
    try:
        while not stop():
            try:
                resp = session.get(media_url, timeout=(10, 15))
            except requests.RequestException as exc:
                raise StreamError("playlist fetch failed: {}".format(exc))
            if resp.status_code != 200:
                raise StreamError("playlist HTTP {}".format(resp.status_code))
            text, base = resp.text, resp.url
            lines = [l.strip() for l in text.splitlines()]

            if any(l.startswith("#EXT-X-STREAM-INF") for l in lines):
                best, best_bw = None, -1
                for idx, line in enumerate(lines):
                    if line.startswith("#EXT-X-STREAM-INF"):
                        m = re.search(r"BANDWIDTH=(\d+)", line)
                        bw = int(m.group(1)) if m else 0
                        nxt = next((l for l in lines[idx + 1:] if l and not l.startswith("#")), None)
                        if nxt and bw > best_bw:
                            best, best_bw = urljoin(base, nxt), bw
                if not best:
                    raise StreamError("master playlist has no variants")
                media_url = best
                continue

            m = re.search(r"#EXT-X-MEDIA-SEQUENCE:(\d+)", text)
            seq0 = int(m.group(1)) if m else 0
            m = re.search(r"#EXT-X-TARGETDURATION:(\d+(?:\.\d+)?)", text)
            target = float(m.group(1)) if m else 6.0
            segments = [urljoin(base, l) for l in lines if l and not l.startswith("#")]

            if last_seq is None:
                start = max(0, len(segments) - start_segments)
            else:
                start = last_seq + 1 - seq0
                if start < 0 or start > len(segments):
                    start = max(0, len(segments) - start_segments)

            new = list(enumerate(segments))[start:]
            if not new:
                idle_polls += 1
                if idle_polls * target / 2 > 60:
                    raise StreamError("playlist stopped advancing")
                time.sleep(max(1.0, target / 2))
                continue
            idle_polls = 0

            for idx, seg_url in new:
                if stop():
                    return
                try:
                    seg = session.get(seg_url, timeout=(10, 20))
                except requests.RequestException as exc:
                    raise StreamError("segment fetch failed: {}".format(exc))
                if seg.status_code != 200:
                    raise StreamError("segment HTTP {}".format(seg.status_code))
                last_seq = seq0 + idx
                audio = demux.feed(seg.content)
                if audio:
                    yield audio
            time.sleep(max(1.0, target / 2))
    finally:
        session.close()


# --------------------------------------------------------------------------------------
# Storage
# --------------------------------------------------------------------------------------

class Store:
    """SQLite store for listening sessions and song plays, keyed by station (provider:code)."""

    def __init__(self, path):
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(path, check_same_thread=False)
        with self.lock:
            c = self.conn
            c.execute("""CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                station TEXT, dev_id INTEGER,
                started REAL, ended REAL, heartbeat REAL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS plays (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                station TEXT, dev_id INTEGER, played_at REAL,
                artist TEXT, title TEXT, duration INTEGER,
                track_id TEXT, show TEXT, listening INTEGER)""")
            c.execute("CREATE UNIQUE INDEX IF NOT EXISTS plays_unique ON plays(station, played_at)")
            c.execute("CREATE INDEX IF NOT EXISTS sessions_station ON sessions(station, started)")
            c.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
            c.commit()

    def get_meta(self, key):
        with self.lock:
            row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def set_meta(self, key, value):
        with self.lock:
            self.conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, value))
            self.conn.commit()

    def import_rayo_radio(self, old_path):
        """Import history from the earlier Rayo Radio plugin (stations become rayo:<code>)."""
        with self.lock:
            c = self.conn
            c.execute("ATTACH DATABASE ? AS old", (old_path,))
            try:
                c.execute("""INSERT INTO sessions (station, dev_id, started, ended, heartbeat)
                             SELECT 'rayo:' || station, dev_id, started,
                                    COALESCE(ended, heartbeat, started), heartbeat FROM old.sessions""")
                c.execute("""INSERT OR IGNORE INTO plays (station, dev_id, played_at, artist, title,
                             duration, track_id, show, listening)
                             SELECT 'rayo:' || station, dev_id, played_at, artist, title, duration,
                                    CAST(track_id AS TEXT), show, listening FROM old.plays""")
                sessions = c.execute("SELECT COUNT(*) FROM old.sessions").fetchone()[0]
                plays = c.execute("SELECT COUNT(*) FROM old.plays").fetchone()[0]
                c.commit()
            finally:
                c.execute("DETACH DATABASE old")
        return sessions, plays

    def close_orphans(self):
        with self.lock:
            self.conn.execute("UPDATE sessions SET ended = COALESCE(heartbeat, started) WHERE ended IS NULL")
            self.conn.commit()

    def start_session(self, station, dev_id, started):
        with self.lock:
            cur = self.conn.execute(
                "INSERT INTO sessions (station, dev_id, started, heartbeat) VALUES (?, ?, ?, ?)",
                (station, dev_id, started, started))
            self.conn.commit()
            return cur.lastrowid

    def heartbeat(self, session_id, ts):
        with self.lock:
            self.conn.execute("UPDATE sessions SET heartbeat = ? WHERE id = ?", (ts, session_id))
            self.conn.commit()

    def end_session(self, session_id, ended):
        with self.lock:
            self.conn.execute("UPDATE sessions SET ended = ?, heartbeat = ? WHERE id = ?",
                              (ended, ended, session_id))
            self.conn.commit()

    def minutes(self, station, since, now=None):
        now = now or time.time()
        with self.lock:
            rows = self.conn.execute(
                "SELECT started, COALESCE(ended, ?) FROM sessions WHERE station = ? AND COALESCE(ended, ?) > ?",
                (now, station, now, since)).fetchall()
        total = sum(max(0.0, min(end, now) - max(start, since)) for start, end in rows)
        return round(total / 60.0, 1)

    def log_play(self, station, dev_id, played_at, artist, title, duration, track_id, show, listening):
        with self.lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO plays (station, dev_id, played_at, artist, title, duration, "
                "track_id, show, listening) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (station, dev_id, played_at, artist, title, duration,
                 str(track_id) if track_id is not None else None, show, int(bool(listening))))
            self.conn.commit()
            return cur.rowcount > 0

    def mark_heard(self, station, played_at):
        with self.lock:
            self.conn.execute("UPDATE plays SET listening = 1 WHERE station = ? AND played_at = ?",
                              (station, played_at))
            self.conn.commit()

    def songs_heard(self, station, since):
        with self.lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM plays WHERE station = ? AND listening = 1 AND played_at >= ?",
                (station, since)).fetchone()
        return row[0] if row else 0

    def top_artists(self, since, limit=10):
        with self.lock:
            return self.conn.execute(
                "SELECT artist, COUNT(*) AS n FROM plays WHERE listening = 1 AND played_at >= ? "
                "AND artist != '' GROUP BY artist COLLATE NOCASE ORDER BY n DESC LIMIT ?",
                (since, limit)).fetchall()

    def top_songs(self, since, limit=10):
        with self.lock:
            return self.conn.execute(
                "SELECT artist, title, COUNT(*) AS n FROM plays WHERE listening = 1 AND played_at >= ? "
                "AND title != '' GROUP BY artist COLLATE NOCASE, title COLLATE NOCASE "
                "ORDER BY n DESC LIMIT ?", (since, limit)).fetchall()

    def recent_plays(self, limit=50):
        with self.lock:
            return self.conn.execute(
                "SELECT station, artist, title, played_at FROM plays WHERE listening = 1 "
                "ORDER BY played_at DESC LIMIT ?", (limit,)).fetchall()

    def close(self):
        with self.lock:
            self.conn.close()


# --------------------------------------------------------------------------------------
# Minimal WebSocket client (stdlib only)
# --------------------------------------------------------------------------------------

import base64 as _b64
import json as _json
import os as _os
import socket as _socket
import ssl as _ssl
import struct as _struct


class WebSocketClosed(Exception):
    pass


class SimpleWebSocket:
    """Just enough of RFC 6455 for a JSON push feed: text frames, ping/pong, close."""

    def __init__(self, host, path, origin=None, timeout=15):
        raw = _socket.create_connection((host, 443), timeout=timeout)
        self.sock = _ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        key = _b64.b64encode(_os.urandom(16)).decode()
        lines = ["GET {} HTTP/1.1".format(path), "Host: {}".format(host), "Upgrade: websocket",
                 "Connection: Upgrade", "Sec-WebSocket-Key: {}".format(key), "Sec-WebSocket-Version: 13",
                 "User-Agent: {}".format(USER_AGENT)]
        if origin:
            lines.append("Origin: {}".format(origin))
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = self.sock.recv(1)
            if not chunk:
                raise WebSocketClosed("handshake failed")
            resp += chunk
        status = resp.split(b"\r\n", 1)[0]
        if b" 101 " not in status:
            raise WebSocketClosed("handshake refused: {}".format(status.decode(errors="replace")))
        self.lock = threading.Lock()

    def _send_frame(self, opcode, data):
        mask = _os.urandom(4)
        n = len(data)
        header = bytes([0x80 | opcode])
        if n < 126:
            header += bytes([0x80 | n])
        elif n < 65536:
            header += bytes([0x80 | 126]) + _struct.pack(">H", n)
        else:
            header += bytes([0x80 | 127]) + _struct.pack(">Q", n)
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self.lock:
            self.sock.sendall(header + mask + payload)

    def send_json(self, obj):
        self._send_frame(0x1, _json.dumps(obj).encode())

    def ping(self):
        self._send_frame(0x9, b"")

    def _recv_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise WebSocketClosed("connection closed")
            buf += chunk
        return buf

    def recv_text(self):
        """Block until a complete text message arrives (raises socket.timeout on idle)."""
        message = b""
        while True:
            h = self._recv_exact(2)
            fin, opcode, n = h[0] & 0x80, h[0] & 0x0F, h[1] & 0x7F
            if n == 126:
                n = _struct.unpack(">H", self._recv_exact(2))[0]
            elif n == 127:
                n = _struct.unpack(">Q", self._recv_exact(8))[0]
            if h[1] & 0x80:
                mask = self._recv_exact(4)
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(self._recv_exact(n)))
            else:
                data = self._recv_exact(n)
            if opcode == 0x8:
                raise WebSocketClosed("server closed the connection")
            if opcode == 0x9:
                self._send_frame(0xA, data)
                continue
            if opcode == 0xA:
                continue
            message += data
            if fin:
                return message.decode("utf-8", errors="replace")

    def settimeout(self, t):
        self.sock.settimeout(t)

    def close(self):
        try:
            self._send_frame(0x8, b"")
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass
