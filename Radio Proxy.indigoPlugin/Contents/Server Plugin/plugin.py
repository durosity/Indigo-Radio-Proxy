#! /usr/bin/env python
# -*- coding: utf-8 -*-
"""
Radio Proxy - Indigo plugin
Copyright (c) 2026 Durosity. MIT License.

Serves internet radio stations at fixed local URLs so they can be played in
Triode or any other player, while tracking listening time and songs.

Providers:
  - Global (Heart, Capital, Smooth, LBC, Classic FM, Radio X, Gold): free Icecast
    streams found from Global Player's pages; now playing is pushed over Global's
    metadata WebSocket and injected as ICY titles (Global's own are blank).
  - Rayo (Bauer Media): stream URLs carry a timestamp key ("aw_0_1st.skey") that
    expires after ~6-8 hours; a fresh one is stamped on every connection.
  - BBC: HLS streams listed in a community-maintained gist, which is re-checked
    periodically so changed URLs are picked up automatically. HLS is converted to
    a continuous AAC stream so it behaves like any other station.

Requests arriving through a Cloudflare Tunnel (Cf-Connecting-IP header) must
carry the remote access token as the first path segment.
"""

import json
import logging
import os
import queue
import re
import secrets
import select
import shutil
import socket
import subprocess
import threading
import time
from datetime import datetime
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

try:
    import indigo
except ImportError:  # pragma: no cover
    indigo = None

import radio_core as rc
from providers import BBCProvider, GlobalProvider, RayoProvider

STOP_GRACE_SECONDS = 8
STATS_INTERVAL_SECONDS = 60
MIN_POLL_SECONDS = 10
MAX_UPSTREAM_FAILURES = 6
HTTP_RETRY_SECONDS = 10
LISTENING_POLL_SECONDS = 15
BBC_POLLS_PER_TICK = 4

NONE_ID = "_none"   # placeholder for menus with nothing to choose
PATH_RE = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
RESERVED_PATHS = {"playlist.m3u", "stations.m3u", "status.json", "index.html", "api"}
LOGO_MAX_AGE = 7 * 86400
SSE_KEEPALIVE_SECONDS = 15
SONG_KEYS = ("artist", "title", "track_id", "start_ts", "duration", "artwork")
SONG_END_GRACE = 3          # seconds after a song's end before switching to the show details
DEFAULT_STREAM_LAG = 10     # assumed stream delay behind the broadcast until it has been measured
SHOW_KEYS = ("show_title", "show_desc", "show_start_ts", "show_id", "show_end_ts")
API_VERSION = 1
DEVICE_TYPES = {"rayoStation": "rayo", "bbcStation": "bbc", "globalStation": "global"}
LEGACY_PLUGIN_ID = "com.durosity.indigoplugin.rayoradio"


# --------------------------------------------------------------------------------------
# Live events for app clients (Server-Sent Events)
# --------------------------------------------------------------------------------------

class EventHub:
    def __init__(self):
        self.lock = threading.Lock()
        self.queues = []

    def subscribe(self):
        q = queue.Queue(maxsize=500)
        with self.lock:
            self.queues.append(q)
        return q

    def unsubscribe(self, q):
        with self.lock:
            if q in self.queues:
                self.queues.remove(q)

    def publish(self, event_type, data):
        with self.lock:
            targets = list(self.queues)
        for q in targets:
            try:
                q.put_nowait((event_type, data))
            except queue.Full:
                pass

    @property
    def listeners(self):
        with self.lock:
            return len(self.queues)


# --------------------------------------------------------------------------------------
# HTTP server
# --------------------------------------------------------------------------------------

class ProxyHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, handler, plugin):
        self.plugin = plugin
        self.stopping = False
        super().__init__(address, handler)


class StreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    server_version = "RadioProxy/2.0"

    def client_ip(self):
        return self.headers.get("Cf-Connecting-IP") or self.client_address[0]

    def is_remote(self):
        return bool(self.headers.get("Cf-Connecting-IP") or self.headers.get("Cf-Ray"))

    def log_message(self, fmt, *args):
        self.server.plugin.logger.debug("HTTP {}{} - {}".format(
            self.client_ip(), " (tunnel)" if self.is_remote() else "", fmt % args))

    def client_gone(self):
        """True once the player has closed its connection."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if readable:
                return self.connection.recv(1, socket.MSG_PEEK) == b""
        except (OSError, ValueError):
            return True
        return False

    def do_HEAD(self):
        self._route(head=True)

    def do_GET(self):
        self._route(head=False)

    def _route(self, head):
        plugin = self.server.plugin
        split = urlsplit(self.path)
        path = unquote(split.path).strip("/")
        remote = self.is_remote()

        token = plugin.remote_token()
        authed = False
        if token:
            first, _, rest = path.partition("/")
            if secrets.compare_digest(first, token):
                path, authed = rest, True
            elif secrets.compare_digest((parse_qs(split.query).get("key") or [""])[0], token):
                authed = True
        if remote and not (authed and plugin.remote_enabled()):
            plugin.logger.debug("Rejected tunnel request from {} without a valid token".format(self.client_ip()))
            return self._send_body(404, "text/plain; charset=utf-8", "Not found\n", head)

        lower = path.lower()
        try:
            if lower in ("", "index.html"):
                return self._send_body(200, "text/html; charset=utf-8", plugin.render_index(remote), head)
            if lower in ("playlist.m3u", "stations.m3u"):
                return self._send_body(200, "audio/x-mpegurl; charset=utf-8", plugin.render_m3u(remote), head)
            if lower == "status.json":
                return self._send_body(200, "application/json", plugin.render_status(), head)
            if lower == "api" or lower.startswith("api/"):
                return self._api(plugin, path[4:] if lower.startswith("api/") else "", head)
            dev_id = plugin.dev_for_path(path)
            if dev_id is None:
                return self._send_body(404, "text/plain; charset=utf-8", "Unknown station\n", head)
            rt = plugin.devices.get(dev_id)
            if rt and rt["mode"] == "redirect":
                return self._redirect(plugin, dev_id, head)
            return self._proxy(plugin, dev_id, head)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    # ---- app API -------------------------------------------------------------------
    def _json(self, code, obj, head):
        body = json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def _api(self, plugin, sub, head):
        sub = sub.strip("/")
        lower = sub.lower()
        if lower in ("", "info"):
            return self._json(200, plugin.api_info(), head)
        if lower in ("stations.json", "stations"):
            return self._json(200, {"stations": plugin.api_stations()}, head)
        if lower in ("stats.json", "stats"):
            return self._json(200, plugin.api_stats(), head)
        if lower == "events":
            return self._sse(plugin, head)
        for prefix in ("nowplaying/", "station/"):
            if lower.startswith(prefix):
                dev_id = plugin.dev_for_path(sub[len(prefix):])
                if dev_id is None:
                    return self._json(404, {"error": "unknown station"}, head)
                return self._json(200, plugin.station_json(dev_id), head)
        if lower.startswith("logo/"):
            dev_id = plugin.dev_for_path(sub[5:])
            logo = plugin.logo_file(dev_id) if dev_id is not None else None
            if not logo:
                return self._json(404, {"error": "no logo"}, head)
            path, ctype = logo
            with open(path, "rb") as fh:
                data = fh.read()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "public, max-age=86400")
            self.end_headers()
            if not head:
                self.wfile.write(data)
            return
        return self._json(404, {"error": "unknown endpoint"}, head)

    def _sse(self, plugin, head):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        if head:
            return

        def emit(event, data):
            payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
            self.wfile.write("event: {}\ndata: {}\n\n".format(event, payload).encode("utf-8"))

        q = plugin.events.subscribe()
        plugin.logger.debug("App client {} subscribed to events".format(self.client_ip()))
        try:
            self.wfile.write(b"retry: 5000\n\n")
            emit("snapshot", {"stations": plugin.api_stations()})
            while not self.server.stopping:
                try:
                    event, data = q.get(timeout=SSE_KEEPALIVE_SECONDS)
                except queue.Empty:
                    if self.client_gone():
                        break
                    self.wfile.write(b": keepalive\n\n")
                    continue
                emit(event, data)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, socket.timeout, OSError):
            pass
        finally:
            plugin.events.unsubscribe(q)
            plugin.logger.debug("App client {} left events".format(self.client_ip()))

    def _send_body(self, code, ctype, text, head):
        body = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def _redirect(self, plugin, dev_id, head):
        url = plugin.upstream_url(dev_id)
        if not url:
            return self._send_body(502, "text/plain; charset=utf-8", "Stream unavailable\n", head)
        self.send_response(302)
        self.send_header("Location", url)
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", "0")
        self.end_headers()
        if not head:
            plugin.redirect_served(dev_id)

    def _proxy(self, plugin, dev_id, head):
        rt = plugin.devices.get(dev_id)
        stop = lambda: self.server.stopping or dev_id not in plugin.devices or self.client_gone()
        conn = {"title": None, "key": None, "attached": False}
        on_meta = lambda text: plugin.inband_meta(dev_id, conn, text)
        source, first = plugin.open_source(dev_id, stop, on_meta)
        if source is None:
            return self._send_body(502, "text/plain; charset=utf-8", "Stream unavailable\n", head)

        want_icy = self.headers.get("Icy-MetaData", "0").strip() == "1"
        self.send_response(200)
        self.send_header("Content-Type", rt.get("content_type", "audio/aac"))
        self.send_header("Cache-Control", "no-cache, no-store")
        self.send_header("Pragma", "no-cache")
        self.send_header("icy-name", rt.get("name", "Radio"))
        if want_icy:
            self.send_header("icy-metaint", str(rc.ICY_METAINT))
        self.end_headers()
        if head:
            source.close()
            return

        writer = (rc.IcyWriter(self.wfile, rc.ICY_METAINT, lambda: plugin.conn_title(dev_id, conn))
                  if want_icy else rc.PlainWriter(self.wfile))
        client = self.client_ip() + (" (remote)" if self.is_remote() else "")
        plugin.client_connected(dev_id, client)
        failures = 0
        try:
            writer.write(first)
            while not stop():
                if source is None:
                    time.sleep(min(1 + 2 * failures, 10))
                    source, first = plugin.open_source(dev_id, stop, on_meta)
                    if source is None:
                        failures += 1
                        if failures >= MAX_UPSTREAM_FAILURES:
                            plugin.logger.warning("{}: giving up after {} failed reconnects".format(
                                rt.get("name"), failures))
                            break
                        continue
                    writer.write(first)
                opened = time.time()
                try:
                    for chunk in source:
                        writer.write(chunk)
                    plugin.logger.debug("{}: upstream ended, reconnecting".format(rt.get("name")))
                except rc.StreamError as exc:
                    plugin.logger.debug("{}: {} – reconnecting".format(rt.get("name"), exc))
                finally:
                    source.close()
                    source = None
                failures = failures + 1 if time.time() - opened < 5 else 0
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, socket.timeout, OSError):
            pass
        finally:
            if source is not None:
                source.close()
            plugin.inband_detach(dev_id, conn)
            plugin.client_disconnected(dev_id, client)


# --------------------------------------------------------------------------------------
# Plugin
# --------------------------------------------------------------------------------------

class Plugin(indigo.PluginBase):

    def __init__(self, pluginId, pluginDisplayName, pluginVersion, pluginPrefs, **kwargs):
        super().__init__(pluginId, pluginDisplayName, pluginVersion, pluginPrefs, **kwargs)
        self.debug = bool(pluginPrefs.get("showDebugInfo", False))
        self._apply_log_level()

        self.lock = threading.RLock()
        self.devices = {}
        self.clients = {}
        self.triggers = {}
        self.providers = {}
        self.http = None
        self.http_retry_at = 0
        self.http_bind_failed = False
        self.store = None
        self.data_dir = None
        self.last_stats = 0
        self.rayo_next = 0
        self.warm_queue = queue.Queue()
        self.stop_event = threading.Event()
        self.creating = False
        self.events = EventHub()
        self.logo_lock = threading.Lock()
        self.bonjour = None

    # ---- lifecycle -----------------------------------------------------------------
    def _apply_log_level(self):
        try:
            self.indigo_log_handler.setLevel(logging.DEBUG if self.debug else logging.INFO)
        except AttributeError:
            pass

    def startup(self):
        plugins_dir = os.path.join(indigo.server.getInstallFolderPath(), "Preferences", "Plugins")
        self.data_dir = os.path.join(plugins_dir, self.pluginId)
        os.makedirs(self.data_dir, exist_ok=True)
        self.store = rc.Store(os.path.join(self.data_dir, "radio_proxy.sqlite"))
        self._import_legacy(plugins_dir)
        self.store.close_orphans()

        self.providers = {
            "rayo": RayoProvider(self),
            "bbc": BBCProvider(self, os.path.join(self.data_dir, "bbc_stations.json")),
            "global": GlobalProvider(self, os.path.join(self.data_dir, "global_stations.json")),
        }
        self.providers["global"].on_update = self._global_update
        os.makedirs(os.path.join(self.data_dir, "logos"), exist_ok=True)
        self._ensure_token()
        self._start_http()
        self._start_bonjour()
        threading.Thread(target=self._poller, name="RadioProxyPoller", daemon=True).start()
        threading.Thread(target=self._warmer, name="RadioProxyWarmer", daemon=True).start()

    def _import_legacy(self, plugins_dir):
        if self.store.get_meta("imported_rayo_radio"):
            return
        old = os.path.join(plugins_dir, LEGACY_PLUGIN_ID, "rayo_radio.sqlite")
        if os.path.exists(old):
            try:
                sessions, plays = self.store.import_rayo_radio(old)
                self.logger.info("Imported listening history from Rayo Radio ({} sessions, {} songs)".format(
                    sessions, plays))
            except Exception as exc:
                self.logger.warning("Could not import Rayo Radio history: {}".format(exc))
                return
        self.store.set_meta("imported_rayo_radio", "1")

    def shutdown(self):
        self.stop_event.set()
        if "global" in self.providers:
            self.providers["global"].stop()
        now = time.time()
        for rt in list(self.devices.values()):
            if rt.get("session_id"):
                self.store.end_session(rt["session_id"], now)
        self._stop_bonjour()
        self._stop_http()
        if self.store:
            self.store.close()

    def runConcurrentThread(self):
        try:
            while True:
                now = time.time()
                if self.http is None and now >= self.http_retry_at:
                    self._start_http()
                self._process_listening(now)
                self._expire_songs(now)
                if now - self.last_stats >= STATS_INTERVAL_SECONDS:
                    self.last_stats = now
                    self._update_all_stats(now)
                self.sleep(1)
        except self.StopThread:
            pass

    # ---- HTTP server ---------------------------------------------------------------
    def _start_http(self):
        port = self._port()
        try:
            self.http = ProxyHTTPServer(("", port), StreamHandler, self)
        except OSError as exc:
            self.http = None
            self.http_retry_at = time.time() + HTTP_RETRY_SECONDS
            if not self.http_bind_failed:
                self.logger.error("Could not start HTTP server on port {}: {} – retrying every {}s. "
                                  "Check what is using it with: lsof -nP -iTCP:{} -sTCP:LISTEN".format(
                                      port, exc, HTTP_RETRY_SECONDS, port))
            self.http_bind_failed = True
            return False
        threading.Thread(target=self.http.serve_forever, name="RadioProxyHTTP", daemon=True).start()
        if self.http_bind_failed:
            self.logger.info("Port {} is free again".format(port))
        self.http_bind_failed = False
        self.logger.info("Serving stations at http://{}:{}/".format(self._host(), port))
        return True

    def _stop_http(self):
        if self.http:
            self.http.stopping = True
            try:
                self.http.shutdown()
                self.http.server_close()
            except Exception as exc:
                self.logger.debug("HTTP shutdown: {}".format(exc))
            self.http = None

    # ---- prefs ---------------------------------------------------------------------
    def _port(self):
        try:
            return int(self.pluginPrefs.get("httpPort", 8780))
        except (TypeError, ValueError):
            return 8780

    def _host(self):
        host = (self.pluginPrefs.get("hostName") or "").strip()
        if host:
            return host
        host = socket.gethostname()
        return host if "." in host else host + ".local"

    def listener_id(self):
        if self.pluginPrefs.get("sendListenerId", False):
            return (self.pluginPrefs.get("listenerId") or "").strip()
        return ""

    def _max_poll(self):
        try:
            return max(MIN_POLL_SECONDS, int(self.pluginPrefs.get("maxPollSeconds", 90)))
        except (TypeError, ValueError):
            return 90

    def _bbc_idle_seconds(self):
        try:
            return max(0, int(self.pluginPrefs.get("bbcIdleMinutes", 5))) * 60
        except (TypeError, ValueError):
            return 300

    def _gist_hours(self):
        try:
            return max(1, int(self.pluginPrefs.get("bbcListHours", 12)))
        except (TypeError, ValueError):
            return 12

    def remote_enabled(self):
        return bool(self.pluginPrefs.get("enableRemote", False))

    def remote_token(self):
        return (self.pluginPrefs.get("remoteToken") or "").strip()

    def _ensure_token(self):
        if self.remote_enabled() and not self.remote_token():
            self.pluginPrefs["remoteToken"] = secrets.token_urlsafe(16)
            self.logger.info("Generated a new remote access token")

    def _public_base(self):
        base = (self.pluginPrefs.get("publicBaseUrl") or "").strip().rstrip("/")
        if base and "://" not in base:
            base = "https://" + base
        return base

    def local_url(self, path):
        return "http://{}:{}/{}".format(self._host(), self._port(), path)

    def remote_url(self, path):
        base = self._public_base()
        if not (self.remote_enabled() and base and self.remote_token()):
            return ""
        return "{}/{}/{}".format(base, self.remote_token(), path)

    def validatePrefsConfigUi(self, valuesDict):
        errors = indigo.Dict()
        try:
            port = int(valuesDict.get("httpPort", ""))
            if not 1024 <= port <= 65535:
                raise ValueError
        except ValueError:
            errors["httpPort"] = "Enter a port between 1024 and 65535."
        if valuesDict.get("sendListenerId") and not str(valuesDict.get("listenerId", "")).strip().isdigit():
            errors["listenerId"] = "The listener ID should be a number."
        for field, minimum in (("maxPollSeconds", MIN_POLL_SECONDS), ("bbcIdleMinutes", 0), ("bbcListHours", 1)):
            try:
                if int(valuesDict.get(field, "")) < minimum:
                    raise ValueError
            except ValueError:
                errors[field] = "Enter a whole number, {} or more.".format(minimum)
        if valuesDict.get("enableRemote"):
            if not str(valuesDict.get("publicBaseUrl", "")).strip():
                errors["publicBaseUrl"] = "Enter the Cloudflare hostname, e.g. https://radio.example.com"
            token = str(valuesDict.get("remoteToken", "")).strip()
            if not token:
                valuesDict["remoteToken"] = secrets.token_urlsafe(16)
            elif not PATH_RE.match(token) or len(token) < 12:
                errors["remoteToken"] = "Use at least 12 letters, numbers, dashes or underscores."
        if errors:
            return False, valuesDict, errors
        return True, valuesDict

    def closedPrefsConfigUi(self, valuesDict, userCancelled):
        if userCancelled:
            return
        for key, value in valuesDict.items():
            self.pluginPrefs[key] = value
        old_port = int(self.http.server_address[1]) if self.http else None
        self.debug = bool(valuesDict.get("showDebugInfo", False))
        self._apply_log_level()
        if old_port != self._port():
            self._stop_http()
            self.http_bind_failed = False
            self._start_http()
        self._stop_bonjour()
        self._start_bonjour()
        for dev_id in list(self.devices):
            self._refresh_urls(dev_id)
            self.warm_queue.put(dev_id)

    # ---- devices -------------------------------------------------------------------
    @staticmethod
    def _provider_key(type_id):
        return DEVICE_TYPES.get(type_id, "rayo")

    def deviceStartComm(self, dev):
        dev.stateListOrDisplayStateIdChanged()
        props = dev.pluginProps
        prov = self._provider_key(dev.deviceTypeId)
        code = props.get("stationCode") or props.get("brandCode") or ""
        rt = {
            "provider": prov,
            "code": code,
            "key": "{}:{}".format(prov, code),
            "brand": props.get("brandCode") or code,
            "name": dev.states.get("stationName") or self.providers[prov].station_name(code) or dev.name,
            "path": (props.get("path") or code).strip(),
            "mode": props.get("mode", "proxy"),
            "pref": props.get("streamPref", "prem_hq_aac"),
            "bbc_region": props.get("bbcRegion", "uk"),
            "bbc_bitrate": props.get("bbcBitrate", "320000"),
            "kind": None,
            "content_type": "audio/aac",
            "stream_base": "",
            "stream_label": "",
            "streams_ts": 0,
            "stream_lock": threading.Lock(),
            "listening": False,
            "zero_since": None,
            "session_id": None,
            "last_clients": 0,
            "track_key": None,
            "track_start": None,
            "show_key": None,
            "now_playing": "",
            "show_title": "",
            "np_due": 0,
            "herald": None,
            "aliases": [a.strip() for a in (props.get("aliases") or "").split(",") if a.strip()],
            "np_info": {},
            "last_published": None,
            "inband_conns": 0,
            "inband_key": None,
            "inband_song": None,
            "inband_ends": {},
            "stream_lag": None,
            "show_raw": {},
        }
        with self.lock:
            self.devices[dev.id] = rt
            self.clients.setdefault(dev.id, 0)
        dev.updateStatesOnServer([
            {"key": "provider", "value": self.providers[prov].label},
            {"key": "stationCode", "value": code},
            {"key": "clients", "value": 0},
            {"key": "status", "value": "starting"},
        ])
        dev.updateStateOnServer("onOffState", False, uiValue="idle")
        dev.updateStateImageOnServer(indigo.kStateImageSel.SensorOff)
        self._refresh_urls(dev.id)
        self._update_stats(dev.id)
        self.warm_queue.put(dev.id)
        self.rayo_next = 0
        self.events.publish("stations", {"reason": "added", "path": rt["path"]})

    def deviceStopComm(self, dev):
        with self.lock:
            rt = self.devices.pop(dev.id, None)
            self.clients.pop(dev.id, None)
        if rt and rt.get("herald") and not any(o.get("herald") == rt["herald"] for o in self.devices.values()):
            self.providers["global"].unsubscribe(rt["herald"])
        if rt and rt.get("session_id"):
            self.store.end_session(rt["session_id"], time.time())
        if rt:
            self.events.publish("stations", {"reason": "removed", "path": rt["path"]})

    def _refresh_urls(self, dev_id):
        rt = self.devices.get(dev_id)
        if not rt:
            return
        try:
            dev = indigo.devices[dev_id]
        except KeyError:
            return
        url = self.local_url(rt["path"])
        dev.updateStatesOnServer([
            {"key": "localUrl", "value": url},
            {"key": "remoteUrl", "value": self.remote_url(rt["path"])},
        ])
        props = dev.pluginProps
        if props.get("address") != url:
            props["address"] = url
            dev.replacePluginPropsOnServer(props)

    def _existing_paths(self, exclude_id=None):
        paths = set()
        for d in indigo.devices.iter("self"):
            if d.id == exclude_id:
                continue
            p = (d.pluginProps.get("path") or d.pluginProps.get("stationCode") or "").strip().lower()
            if p:
                paths.add(p)
        return paths

    def validateDeviceConfigUi(self, valuesDict, typeId, devId):
        errors = indigo.Dict()
        prov = self._provider_key(typeId)
        for field in ("brandCode", "stationCode"):
            if valuesDict.get(field) == NONE_ID:
                valuesDict[field] = ""
        if prov in ("rayo", "global"):
            brand = valuesDict.get("brandCode", "")
            if not brand:
                errors["brandCode"] = "Choose a station."
            code = valuesDict.get("stationCode", "")
            if prov == "global" and brand and not code.startswith(brand + "/"):
                valuesDict["stationCode"] = self.providers["global"].default_code(brand)
            elif not code:
                valuesDict["stationCode"] = brand
        elif not valuesDict.get("stationCode"):
            errors["stationCode"] = "Choose a station."
        code = valuesDict.get("stationCode", "")
        path = (valuesDict.get("path") or "").strip()
        if not path and code:
            path = rc.slugify(self.providers[prov].station_name(code))
        if not PATH_RE.match(path) or path.lower() in RESERVED_PATHS:
            errors["path"] = "Use letters, numbers, dashes or underscores only (max 40)."
        elif path.lower() in self._existing_paths(exclude_id=devId):
            errors["path"] = "'{}' is already used by another station.".format(path)
        if errors:
            return False, valuesDict, errors
        valuesDict["path"] = path
        valuesDict["address"] = self.local_url(path)
        return True, valuesDict

    def dev_for_path(self, path):
        lower = path.lower()
        for dev_id, rt in list(self.devices.items()):
            if rt["path"].lower() == lower:
                return dev_id
        return None

    # ---- config UI lists -----------------------------------------------------------
    def rayoBrandMenu(self, filter="", valuesDict=None, typeId="", targetId=0):
        items = self.providers["rayo"].brand_menu()
        return items or [(NONE_ID, "Station list unavailable – try again shortly")]

    def rayoRegionMenu(self, filter="", valuesDict=None, typeId="", targetId=0):
        return self.providers["rayo"].region_menu((valuesDict or {}).get("brandCode", ""))

    def rayoBrandChanged(self, valuesDict, typeId="", devId=0):
        brand = valuesDict.get("brandCode", "")
        valuesDict["stationCode"] = "" if brand == NONE_ID else brand
        return valuesDict

    def globalBrandMenu(self, filter="", valuesDict=None, typeId="", targetId=0):
        items = self.providers["global"].brand_menu()
        return items or [(NONE_ID, "Station list unavailable – try again shortly")]

    def globalRegionMenu(self, filter="", valuesDict=None, typeId="", targetId=0):
        brand = (valuesDict or {}).get("brandCode", "")
        if not brand or brand == NONE_ID:
            return [(NONE_ID, "Choose a station first")]
        return self.providers["global"].region_menu(brand)

    def globalBrandChanged(self, valuesDict, typeId="", devId=0):
        brand = valuesDict.get("brandCode", "")
        valuesDict["stationCode"] = "" if brand == NONE_ID else self.providers["global"].default_code(brand)
        return valuesDict

    def bbcStationMenu(self, filter="", valuesDict=None, typeId="", targetId=0):
        items = self.providers["bbc"].brand_menu()
        return items or [(NONE_ID, "BBC station list unavailable – try again shortly")]

    def stationDeviceList(self, filter="", valuesDict=None, typeId="", targetId=0):
        return [("any", "Any station")] + [(str(d.id), d.name) for d in indigo.devices.iter("self")]

    # ---- streams -------------------------------------------------------------------
    def ensure_streams(self, dev_id, force=False):
        rt = self.devices.get(dev_id)
        if not rt:
            return False
        provider = self.providers[rt["provider"]]
        with rt["stream_lock"]:
            if not force and rt["stream_base"] and time.time() - rt["streams_ts"] < 6 * 3600:
                return True
            previous = rt["stream_base"]
            if not provider.resolve_stream(rt):
                self._set_status(dev_id, "no stream")
                return bool(rt["stream_base"])
            rt["streams_ts"] = time.time()
        try:
            indigo.devices[dev_id].updateStatesOnServer([
                {"key": "stationName", "value": rt["name"]},
                {"key": "streamUrl", "value": rt["stream_base"].split("?")[0]},
                {"key": "streamType", "value": rt["stream_label"]},
                {"key": "status", "value": "listening" if rt["listening"] else "ready"},
            ])
        except KeyError:
            pass
        if previous and previous != rt["stream_base"]:
            self.logger.info("{}: stream URL updated".format(rt["name"]))
        return True

    def upstream_url(self, dev_id):
        rt = self.devices.get(dev_id)
        if not rt or not self.ensure_streams(dev_id):
            return ""
        return self.providers[rt["provider"]].upstream_url(rt)

    def open_source(self, dev_id, stop, on_meta=None):
        """Open an audio source and read its first chunk. Returns (generator, first) or (None, None)."""
        rt = self.devices.get(dev_id)
        url = self.upstream_url(dev_id)
        if not url:
            return None, None
        provider = self.providers[rt["provider"]]
        self.logger.debug("{}: connecting to {}".format(rt["name"], self._redact(url)))
        if rt["kind"] == "hls":
            source = rc.hls_source(url, provider.request_headers(), stop)
        else:
            use_inband = on_meta if hasattr(provider, "parse_inband") else None
            source = rc.icy_source(url, provider.request_headers(), stop, use_inband)
        try:
            first = next(source)
            return source, first
        except StopIteration:
            self.logger.warning("{}: upstream returned no audio".format(rt["name"]))
        except rc.StreamError as exc:
            self.logger.warning("{}: upstream failed ({})".format(rt["name"], exc))
            rt["streams_ts"] = 0
        source.close()
        return None, None

    @staticmethod
    def _redact(url):
        return re.sub(r"((?:listenerid|user_id)=)[^&]+", r"\1•••", url)

    def icy_title(self, dev_id):
        rt = self.devices.get(dev_id)
        if not rt:
            return ""
        return rt.get("now_playing") or rt.get("show_title") or rt.get("name", "")

    def _warmer(self):
        """Resolve stream details in the background so device states fill in."""
        while not self.stop_event.is_set():
            try:
                dev_id = self.warm_queue.get(timeout=1)
            except queue.Empty:
                continue
            if dev_id in self.devices:
                if self.ensure_streams(dev_id, force=True):
                    self._set_status(dev_id, "listening" if self.devices[dev_id]["listening"] else "ready")
                time.sleep(0.2)

    # ---- client tracking -----------------------------------------------------------
    def client_connected(self, dev_id, client):
        with self.lock:
            self.clients[dev_id] = self.clients.get(dev_id, 0) + 1
        self.logger.debug("Player {} connected to {}".format(client, self.devices.get(dev_id, {}).get("name")))

    def client_disconnected(self, dev_id, client):
        with self.lock:
            if dev_id in self.clients:
                self.clients[dev_id] = max(0, self.clients[dev_id] - 1)
        self.logger.debug("Player {} disconnected from {}".format(client, self.devices.get(dev_id, {}).get("name")))

    def redirect_served(self, dev_id):
        rt = self.devices.get(dev_id)
        if not rt:
            return
        try:
            indigo.devices[dev_id].updateStateOnServer("lastListened", rc.local_string(time.time()))
        except KeyError:
            pass
        self.logger.info("{}: player redirected to the live stream".format(rt["name"]))

    def _process_listening(self, now):
        for dev_id, rt in list(self.devices.items()):
            with self.lock:
                count = self.clients.get(dev_id, 0)
            if count != rt["last_clients"]:
                rt["last_clients"] = count
                try:
                    indigo.devices[dev_id].updateStateOnServer("clients", count)
                except KeyError:
                    continue
            if count > 0:
                rt["zero_since"] = None
                if not rt["listening"]:
                    self._listening_started(dev_id, rt, now)
            elif rt["listening"]:
                if rt["zero_since"] is None:
                    rt["zero_since"] = now
                elif now - rt["zero_since"] >= STOP_GRACE_SECONDS:
                    self._listening_stopped(dev_id, rt, rt["zero_since"])

    def _listening_started(self, dev_id, rt, now):
        rt["listening"] = True
        rt["np_due"] = 0
        rt["session_id"] = self.store.start_session(rt["key"], dev_id, now)
        if rt.get("track_start") and rt.get("now_playing"):
            self.store.mark_heard(rt["key"], rt["track_start"])
        dev = indigo.devices[dev_id]
        dev.updateStateOnServer("onOffState", True, uiValue=self._ui_text(rt))
        dev.updateStateImageOnServer(indigo.kStateImageSel.SensorOn)
        dev.updateStateOnServer("status", "listening")
        self.logger.info("{}: listening started".format(dev.name))
        self._fire("listeningStarted", dev_id)
        self._publish_station(dev_id)

    def _listening_stopped(self, dev_id, rt, ended):
        rt["listening"] = False
        rt["zero_since"] = None
        if rt.get("session_id"):
            self.store.end_session(rt["session_id"], ended)
            rt["session_id"] = None
        dev = indigo.devices[dev_id]
        dev.updateStatesOnServer([
            {"key": "lastListened", "value": rc.local_string(ended)},
            {"key": "status", "value": "ready"},
        ])
        dev.updateStateOnServer("onOffState", False, uiValue="idle")
        dev.updateStateImageOnServer(indigo.kStateImageSel.SensorOff)
        self.logger.info("{}: listening stopped".format(dev.name))
        self._update_stats(dev_id)
        self._fire("listeningStopped", dev_id)
        self._publish_station(dev_id)

    def _ui_text(self, rt):
        text = rt.get("now_playing") or rt.get("show_title") or "listening"
        return text if len(text) <= 60 else text[:57] + "…"

    # ---- stats ---------------------------------------------------------------------
    def _update_all_stats(self, now):
        for dev_id, rt in list(self.devices.items()):
            if rt.get("session_id"):
                self.store.heartbeat(rt["session_id"], now)
            self._update_stats(dev_id, now)

    def _update_stats(self, dev_id, now=None):
        rt = self.devices.get(dev_id)
        if not rt:
            return
        now = now or time.time()
        today = rc.start_of_today()
        try:
            indigo.devices[dev_id].updateStatesOnServer([
                {"key": "minutesToday", "value": self.store.minutes(rt["key"], today, now)},
                {"key": "minutesWeek", "value": self.store.minutes(rt["key"], rc.start_of_week(), now)},
                {"key": "minutesTotal", "value": self.store.minutes(rt["key"], 0, now)},
                {"key": "songsHeardToday", "value": self.store.songs_heard(rt["key"], today)},
            ])
        except KeyError:
            pass

    def _set_status(self, dev_id, text):
        try:
            indigo.devices[dev_id].updateStateOnServer("status", text)
        except KeyError:
            pass

    # ---- now playing ---------------------------------------------------------------
    def _poller(self):
        """Background thread: now-playing for both providers and BBC list refreshes."""
        while not self.stop_event.is_set():
            try:
                self._poll_tick(time.time())
            except Exception as exc:
                self.logger.exception("Poller error: {}".format(exc))
            self.stop_event.wait(1)

    def _poll_tick(self, now):
        max_poll = self._max_poll()

        # BBC stream list (gist)
        bbc = self.providers["bbc"]
        if now - bbc.fetched_ts > self._gist_hours() * 3600:
            changes = bbc.refresh_catalogue()
            if changes:
                self.logger.info("BBC stream list updated: {}".format(", ".join(changes[:10]) +
                                 (" and {} more".format(len(changes) - 10) if len(changes) > 10 else "")))
                for dev_id, rt in list(self.devices.items()):
                    if rt["provider"] == "bbc":
                        self.warm_queue.put(dev_id)

        # Global station list (daily); now playing arrives by WebSocket push
        if any(rt["provider"] == "global" for rt in self.devices.values()):
            self.providers["global"].load_catalogue()

        # Rayo: one call covers every station
        rayo_rts = {d: rt for d, rt in self.devices.items() if rt["provider"] == "rayo"}
        if rayo_rts and now >= self.rayo_next:
            results, due = self.providers["rayo"].poll(rayo_rts)
            for dev_id, info in results.items():
                if dev_id in self.devices:
                    rt = self.devices[dev_id]
                    self._apply_now_playing(dev_id, rt, self._merge_inband(rt, info))
            nxt = due if due else now + max_poll
            self.rayo_next = max(now + MIN_POLL_SECONDS, min(nxt, now + max_poll))

        # BBC: one call per station, listening stations first
        idle = self._bbc_idle_seconds()
        bbc_due = sorted([(rt["np_due"], d) for d, rt in self.devices.items()
                          if rt["provider"] == "bbc" and rt["np_due"] <= now],
                         key=lambda x: (not self.devices[x[1]]["listening"], x[0]))
        for _due, dev_id in bbc_due[:BBC_POLLS_PER_TICK]:
            rt = self.devices.get(dev_id)
            if not rt:
                continue
            info, nxt = bbc.poll_one(rt)
            if info:
                self._apply_now_playing(dev_id, rt, info)
            if rt["listening"]:
                rt["np_due"] = min(nxt or now + LISTENING_POLL_SECONDS, now + LISTENING_POLL_SECONDS)
            elif idle:
                rt["np_due"] = now + idle
            else:
                rt["np_due"] = float("inf")
            rt["np_due"] = max(rt["np_due"], now + MIN_POLL_SECONDS)

    # ---- in-stream (in-band) metadata --------------------------------------------------
    def inband_meta(self, dev_id, conn, text):
        """Called from a proxy thread at the exact point in the audio where metadata appeared."""
        rt = self.devices.get(dev_id)
        if not rt:
            return
        provider = self.providers[rt["provider"]]
        parsed = provider.parse_inband(rc.parse_icy_metadata(text))
        if not parsed:
            return
        if not conn["attached"]:
            conn["attached"] = True
            with self.lock:
                rt["inband_conns"] += 1
        if parsed["key"] == conn["key"]:
            return
        genuine_change = conn["key"] is not None     # not just the title already playing when we connected
        conn["key"] = parsed["key"]
        artist, title = parsed.get("artist", ""), parsed.get("title", "")
        conn["title"] = "{} – {}".format(artist, title) if artist and title else (title or None)
        with self.lock:
            if rt.get("inband_key") == parsed["key"]:
                return              # another player on this station already reported it
            rt["inband_key"] = parsed["key"]
        threading.Thread(target=self._apply_inband, args=(dev_id, parsed, time.time(), genuine_change),
                         daemon=True, name="RadioProxyInband").start()

    def _apply_inband(self, dev_id, parsed, arrived=None, genuine_change=False):
        rt = self.devices.get(dev_id)
        if not rt:
            return
        song = self.providers[rt["provider"]].enrich_inband(parsed)
        if song is None:
            song = {"artist": parsed.get("artist", ""), "title": parsed.get("title", ""),
                    "track_id": parsed.get("track_id") or parsed["key"], "start_ts": time.time(),
                    "duration": 0, "artwork": ""}
        if rt.get("inband_key") != parsed["key"]:
            return                  # superseded while we were fetching details
        # Learn how far the stream runs behind the broadcast: a title that changes in the
        # stream arrives (stream lag) seconds after the song's recorded start.
        if genuine_change and arrived and song.get("start_ts"):
            lag = arrived - song["start_ts"]
            if 0 <= lag <= 120:
                old = rt.get("stream_lag")
                rt["stream_lag"] = lag if old is None else round(0.7 * old + 0.3 * lag, 1)
                self.logger.debug("{}: stream runs {:.0f}s behind the broadcast".format(rt["name"], rt["stream_lag"]))
        # When does this song end in the audio we're relaying?
        if song.get("start_ts") and song.get("duration"):
            lag = rt["stream_lag"] if rt.get("stream_lag") is not None else DEFAULT_STREAM_LAG
            song["ends_at"] = song["start_ts"] + song["duration"] + lag + SONG_END_GRACE
            rt["inband_ends"] = {parsed["key"]: song["ends_at"]}
        rt["inband_song"] = song
        self.logger.debug("{}: in-stream title {} – {}".format(rt["name"], song.get("artist"), song.get("title")))
        self._apply_now_playing(dev_id, rt, dict(rt.get("show_raw") or {}, **song))

    def conn_title(self, dev_id, conn):
        """Title to put in the player's stream: the in-stream song until it ends, then the show."""
        rt = self.devices.get(dev_id)
        if not rt:
            return conn.get("title") or ""
        ends = (rt.get("inband_ends") or {}).get(conn.get("key"))
        if conn.get("title") and not (ends and time.time() > ends):
            return conn["title"]
        return self.icy_title(dev_id)

    def _expire_songs(self, now):
        """Switch to the show details once an in-stream song has finished playing."""
        for dev_id, rt in list(self.devices.items()):
            song = rt.get("inband_song")
            if not song or song.get("ended") or not song.get("ends_at") or now < song["ends_at"]:
                continue
            self.logger.debug("{}: {} – {} has finished".format(rt["name"], song.get("artist"), song.get("title")))
            rt["inband_song"] = {"artist": "", "title": "", "track_id": None, "start_ts": None, "duration": 0,
                                 "artwork": "", "ended": True, "ended_start": song.get("start_ts") or 0}
            info = dict(rt.get("show_raw") or {}, artist="", title="", track_id=None, start_ts=None,
                        duration=0, artwork="")
            self._apply_now_playing(dev_id, rt, info)

    def inband_detach(self, dev_id, conn):
        if not conn.get("attached"):
            return
        rt = self.devices.get(dev_id)
        if not rt:
            return
        with self.lock:
            rt["inband_conns"] = max(0, rt["inband_conns"] - 1)
            last = rt["inband_conns"] == 0
        if last:
            rt["inband_song"], rt["inband_key"] = None, None
            self.rayo_next = 0          # let the feed take over again
            rt["np_due"] = 0

    def _merge_inband(self, rt, info):
        """While a station's audio carries in-stream titles, they win over slower feeds.

        After an in-stream song has ended, the feed is only allowed through if it reports a
        newer song (e.g. one the stream's titles missed); otherwise the show details stay.
        """
        song = rt.get("inband_song")
        if not (rt.get("inband_conns") and song):
            return info
        if song.get("ended") and info.get("artist") and (info.get("start_ts") or 0) > song.get("ended_start", 0) + 5:
            return info
        return dict(info, **{k: song.get(k) for k in SONG_KEYS})

    def _global_update(self, herald, info):
        for dev_id, rt in list(self.devices.items()):
            if rt["provider"] == "global" and rt.get("herald") == herald:
                self._apply_now_playing(dev_id, rt, self._merge_inband(rt, info))

    def _apply_now_playing(self, dev_id, rt, info):
        now = time.time()
        artist, title = info.get("artist", ""), info.get("title", "")
        start_ts, duration = info.get("start_ts"), int(info.get("duration") or 0)
        lag = (rt.get("stream_lag") if rt.get("stream_lag") is not None else DEFAULT_STREAM_LAG) \
            if rt.get("inband_conns") else 0
        song_over = start_ts and duration and now > start_ts + duration + lag + SONG_END_GRACE
        now_text = "{} – {}".format(artist, title) if artist and title and not song_over else ""
        show_title = info.get("show_title", "")
        if show_title:
            rt["show_raw"] = {k: info.get(k) for k in SHOW_KEYS}
        prev = rt.get("np_info") or {}
        rt["now_playing"], rt["show_title"] = now_text, show_title
        rt["np_info"] = {
            "artist": artist if now_text else "", "title": title if now_text else "", "text": now_text,
            "artwork": info.get("artwork", "") if now_text else "",
            "started": rc.local_string(start_ts) if now_text and start_ts else "",
            "duration": duration if now_text else 0,
            "showTitle": show_title, "showDescription": info.get("show_desc", ""),
            "showStart": rc.local_string(info.get("show_start_ts")),
            "showEnd": rc.local_string(info.get("show_end_ts")),
        }

        try:
            dev = indigo.devices[dev_id]
        except KeyError:
            return
        dev.updateStatesOnServer([
            {"key": "nowPlaying", "value": now_text or show_title},
            {"key": "nowPlayingArtist", "value": artist if now_text else ""},
            {"key": "nowPlayingTitle", "value": title if now_text else ""},
            {"key": "nowPlayingArtwork", "value": info.get("artwork", "") if now_text else ""},
            {"key": "nowPlayingStarted", "value": rc.local_string(start_ts) if now_text else ""},
            {"key": "nowPlayingDuration", "value": duration if now_text else 0},
            {"key": "showTitle", "value": show_title},
            {"key": "showDescription", "value": info.get("show_desc", "")},
            {"key": "showStart", "value": rc.local_string(info.get("show_start_ts"))},
        ])
        if rt["listening"]:
            dev.updateStateOnServer("onOffState", True, uiValue=self._ui_text(rt))

        track_key = (info.get("track_id"), start_ts) if info.get("track_id") else (artist, title, start_ts)
        same_song = (artist and (artist, title) == (prev.get("artist"), prev.get("title"))
                     and rt.get("track_start") and abs((start_ts or now) - rt["track_start"]) < 300)
        if same_song and track_key != rt["track_key"]:
            rt["track_key"] = track_key      # same song reported by a different source; not a change
        if artist and title and not song_over and track_key != rt["track_key"]:
            first = rt["track_key"] is None
            rt["track_key"] = track_key
            played_at = start_ts or now
            rt["track_start"] = played_at
            new = self.store.log_play(rt["key"], dev_id, played_at, artist, title, duration,
                                      info.get("track_id"), show_title, rt["listening"])
            if new and rt["listening"]:
                self._update_stats(dev_id)
            if not first:
                self.logger.debug("{}: {}".format(dev.name, now_text))
                self._fire("songChanged", dev_id)
                self._fire("songMatch", dev_id, artist=artist, title=title)

        show_key = (info.get("show_id"), info.get("show_start_ts"))
        if show_title and show_key != rt["show_key"]:
            first = rt["show_key"] is None
            rt["show_key"] = show_key
            if not first:
                self.logger.debug("{}: now on air – {}".format(dev.name, show_title))
                self._fire("showChanged", dev_id)
        self._publish_station(dev_id)

    # ---- triggers ------------------------------------------------------------------
    def triggerStartProcessing(self, trigger):
        self.triggers[trigger.id] = trigger

    def triggerStopProcessing(self, trigger):
        self.triggers.pop(trigger.id, None)

    def _fire(self, event_type, dev_id, artist="", title=""):
        rt = self.devices.get(dev_id, {})
        for trigger in list(self.triggers.values()):
            if trigger.pluginTypeId != event_type:
                continue
            props = trigger.pluginProps
            selected = str(props.get("deviceId", "any") or "any")
            if selected != "any" and selected != str(dev_id):
                continue
            if props.get("onlyWhenListening", False) and not rt.get("listening"):
                continue
            if event_type == "songMatch" and not self._song_matches(props, artist, title):
                continue
            indigo.trigger.execute(trigger)

    @staticmethod
    def _song_matches(props, artist, title):
        needles = [n.strip().lower() for n in (props.get("matchText") or "").split(",") if n.strip()]
        if not needles:
            return False
        field = props.get("matchField", "artist")
        haystacks = {"artist": [artist], "title": [title], "either": [artist, title]}.get(field, [artist])
        exact = props.get("matchType", "contains") == "exact"
        for hay in haystacks:
            hay = (hay or "").lower()
            for needle in needles:
                if (exact and hay == needle) or (not exact and needle in hay):
                    return True
        return False

    # ---- actions -------------------------------------------------------------------
    def actionRefreshNowPlaying(self, action, dev=None):
        self.rayo_next = 0
        for rt in self.devices.values():
            rt["np_due"] = 0

    def actionRefreshStreams(self, action, dev=None):
        dev_id = dev.id if dev else action.deviceId
        if self.ensure_streams(dev_id, force=True):
            self.logger.info("{}: stream info refreshed".format(indigo.devices[dev_id].name))

    # ---- auto-create devices -------------------------------------------------------
    def menuCreateDevices(self, valuesDict, typeId=""):
        errors = indigo.Dict()
        pattern = (valuesDict.get("namePattern") or "").strip()
        if "{name}" not in pattern:
            errors["namePattern"] = "The pattern must include {name}."
        if self.creating:
            errors["provider"] = "Already creating devices – check the log."
        if errors:
            return False, valuesDict, errors
        options = dict(valuesDict)
        threading.Thread(target=self._create_devices, args=(options,), name="RadioProxyCreate",
                         daemon=True).start()
        return True

    def _create_devices(self, opts):
        self.creating = True
        try:
            which = opts.get("provider", "all")
            wanted = {"all": ("rayo", "bbc", "global"), "both": ("rayo", "bbc")}.get(which, (which,))
            variants = bool(opts.get("variants") or opts.get("rayoRegions"))
            pattern = opts.get("namePattern", "Radio - {name}").strip()
            folder_id = self._folder_id(opts.get("folderName", "").strip())
            existing = set()
            for d in indigo.devices.iter("self"):
                prov = self._provider_key(d.deviceTypeId)
                existing.add("{}:{}".format(prov, d.pluginProps.get("stationCode", "")))
            paths = self._existing_paths()

            plan = []
            if "global" in wanted:
                glob = self.providers["global"]
                if not glob.load_catalogue():
                    self.logger.error("Global station list unavailable – skipping Global")
                else:
                    for code, name, brand in glob.station_list(include_variants=variants):
                        plan.append(("global", code, name, {"brandCode": brand, "stationCode": code}))
            if "rayo" in wanted:
                rayo = self.providers["rayo"]
                if not rayo.load_catalogue():
                    self.logger.error("Rayo station list unavailable – skipping Rayo")
                else:
                    for code, name, brand in rayo.station_list(include_variants=variants):
                        plan.append(("rayo", code, name, {
                            "brandCode": brand, "stationCode": code,
                            "streamPref": opts.get("rayoStream", "prem_hq_aac")}))
            if "bbc" in wanted:
                bbc = self.providers["bbc"]
                if not bbc.stations:
                    bbc.refresh_catalogue(force=True)
                for code, name, _b in bbc.station_list():
                    plan.append(("bbc", code, name, {
                        "stationCode": code, "bbcRegion": opts.get("bbcRegion", "uk"),
                        "bbcBitrate": opts.get("bbcBitrate", "320000")}))

            created = skipped = 0
            for prov, code, name, props in plan:
                if "{}:{}".format(prov, code) in existing:
                    skipped += 1
                    continue
                path = rc.slugify(name) if opts.get("pathStyle", "name") == "name" else rc.slugify(code.replace("/", "-"))
                base_path, n = path, 2
                while path.lower() in paths or path.lower() in RESERVED_PATHS:
                    path = "{}-{}".format(base_path[:36], n)
                    n += 1
                paths.add(path.lower())
                dev_name = self._unique_name(pattern.replace("{name}", name)
                                             .replace("{provider}", self.providers[prov].label)
                                             .replace("{code}", code))
                props.update({"SupportsOnState": True, "SupportsSensorValue": False,
                              "SupportsStatusRequest": False, "AllowOnStateChange": False,
                              "mode": opts.get("mode", "proxy"), "path": path,
                              "address": self.local_url(path)})
                try:
                    kwargs = dict(protocol=indigo.kProtocol.Plugin, address=self.local_url(path),
                                  name=dev_name, description="", pluginId=self.pluginId,
                                  deviceTypeId=self.providers[prov].device_type, props=props)
                    if folder_id:
                        kwargs["folder"] = folder_id
                    indigo.device.create(**kwargs)
                    created += 1
                except Exception as exc:
                    self.logger.error("Could not create {}: {}".format(dev_name, exc))
            self.logger.info("Created {} station device{}{}".format(
                created, "" if created == 1 else "s",
                " ({} already existed)".format(skipped) if skipped else ""))
        finally:
            self.creating = False

    def _folder_id(self, name):
        if not name:
            return 0
        try:
            if name in indigo.devices.folders:
                return indigo.devices.folders[name].id
            return indigo.devices.folder.create(name).id
        except Exception as exc:
            self.logger.warning("Could not use folder '{}': {}".format(name, exc))
            return 0

    @staticmethod
    def _unique_name(name):
        candidate, n = name, 2
        while True:
            try:
                indigo.devices[candidate]
            except KeyError:
                return candidate
            candidate = "{} {}".format(name, n)
            n += 1

    # ---- menu items ----------------------------------------------------------------
    def _sorted_stations(self):
        return sorted(self.devices.items(), key=lambda x: x[1]["name"].lower())

    def menuShowUrls(self):
        if not self.devices:
            self.logger.info("No station devices are configured yet.")
            return
        remote = bool(self.remote_url("x"))
        self.logger.info("Station URLs (add these to Triode):")
        for _dev_id, rt in self._sorted_stations():
            self.logger.info("  {:<40} home:   {}".format(rt["name"], self.local_url(rt["path"])))
            if remote:
                self.logger.info("  {:<40} remote: {}".format("", self.remote_url(rt["path"])))
        self.logger.info("  Playlist (home):   {}".format(self.local_url("playlist.m3u")))
        if remote:
            self.logger.info("  Playlist (remote): {}".format(self.remote_url("playlist.m3u")))
        else:
            missing = []
            if not self.remote_enabled():
                missing.append("Remote access is not ticked")
            if not self._public_base():
                missing.append("Public base URL is empty")
            if not self.remote_token():
                missing.append("Access token is empty")
            self.logger.info("  No remote URLs: {} (Plugins → Radio Proxy → Configure…)".format("; ".join(missing)))

    def menuExportPlaylist(self):
        path = os.path.expanduser("~/Desktop/Radio Proxy.m3u")
        try:
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(self.render_m3u())
            self.logger.info("Playlist written to {}".format(path))
        except OSError as exc:
            self.logger.error("Could not write playlist: {}".format(exc))

    def menuListeningReport(self):
        now = time.time()
        today, week = rc.start_of_today(), rc.start_of_week()
        month = now - 30 * 86400
        self.logger.info("Radio Proxy listening report")
        rows = []
        for _dev_id, rt in self._sorted_stations():
            total = self.store.minutes(rt["key"], 0, now)
            if total:
                rows.append((rt["name"], self.store.minutes(rt["key"], today, now),
                             self.store.minutes(rt["key"], week, now), total))
        for name, t, w, a in sorted(rows, key=lambda r: -r[3]):
            self.logger.info("  {:<40} today {:>6.1f} min | week {:>7.1f} min | all time {:>8.1f} min".format(
                name, t, w, a))
        if not rows:
            self.logger.info("  No listening recorded yet.")
        artists = self.store.top_artists(month)
        if artists:
            self.logger.info("  Top artists heard (last 30 days):")
            for artist, count in artists:
                self.logger.info("    {:>3} × {}".format(count, artist))
        songs = self.store.top_songs(month)
        if songs:
            self.logger.info("  Top songs heard (last 30 days):")
            for artist, title, count in songs:
                self.logger.info("    {:>3} × {} – {}".format(count, artist, title))

    def menuRefreshCatalogue(self):
        self.providers["rayo"].load_catalogue(force=True)
        self.providers["global"].load_catalogue(force=True)
        changes = self.providers["bbc"].refresh_catalogue(force=True)
        self.logger.info("Station lists refreshed: {} Global, {} Rayo, {} BBC stations{}".format(
            len(self.providers["global"].stations), len(self.providers["rayo"].stations),
            len(self.providers["bbc"].stations),
            " ({})".format(", ".join(changes)) if changes else ""))
        for dev_id in list(self.devices):
            self.warm_queue.put(dev_id)

    def menuNewToken(self):
        self.pluginPrefs["remoteToken"] = secrets.token_urlsafe(16)
        for dev_id in list(self.devices):
            self._refresh_urls(dev_id)
        self.logger.info("New remote access token generated – update the remote URLs in your players.")
        self.menuShowUrls()

    def menuToggleDebug(self):
        self.debug = not self.debug
        self.pluginPrefs["showDebugInfo"] = self.debug
        self._apply_log_level()
        self.logger.info("Debug logging {}".format("on" if self.debug else "off"))

    # ---- app API -------------------------------------------------------------------
    def _folder_name(self, dev):
        try:
            return indigo.devices.folders[dev.folderId].name if dev.folderId else ""
        except Exception:
            return ""

    def station_json(self, dev_id):
        rt = self.devices.get(dev_id)
        if not rt:
            return {}
        try:
            dev = indigo.devices[dev_id]
            states, group, dev_name = dev.states, self._folder_name(dev), dev.name
        except KeyError:
            states, group, dev_name = {}, "", rt["name"]
        np_ = rt.get("np_info") or {}
        return {
            "id": rt["key"],
            "deviceId": dev_id,
            "deviceName": dev_name,
            "name": rt["name"],
            "provider": self.providers[rt["provider"]].label,
            "providerKey": rt["provider"],
            "path": rt["path"],
            "stream": "/" + rt["path"],
            "contentType": rt.get("content_type", "audio/aac"),
            "streamType": rt.get("stream_label", ""),
            "logo": "/api/logo/" + rt["path"],
            "aliases": rt.get("aliases", []),
            "group": group,
            "mode": rt["mode"],
            "listening": rt["listening"],
            "clients": self.clients.get(dev_id, 0),
            "nowPlaying": {k: np_.get(k, "") for k in ("artist", "title", "text", "artwork", "started", "duration")}
                          if np_.get("text") else None,
            "show": {"title": np_.get("showTitle", ""), "description": np_.get("showDescription", ""),
                     "start": np_.get("showStart", ""), "end": np_.get("showEnd", "")}
                    if np_.get("showTitle") else None,
            "stats": {"minutesToday": states.get("minutesToday", 0), "minutesWeek": states.get("minutesWeek", 0),
                      "minutesTotal": states.get("minutesTotal", 0),
                      "songsHeardToday": states.get("songsHeardToday", 0),
                      "lastListened": states.get("lastListened", "")},
        }

    def api_stations(self):
        return [self.station_json(dev_id) for dev_id, _rt in self._sorted_stations()]

    def api_info(self):
        return {"name": "Radio Proxy", "pluginVersion": self.pluginVersion, "apiVersion": API_VERSION,
                "stations": len(self.devices), "eventClients": self.events.listeners,
                "endpoints": ["/api/stations.json", "/api/nowplaying/<path>", "/api/events",
                              "/api/logo/<path>", "/api/stats.json"]}

    def api_stats(self):
        now = time.time()
        month = now - 30 * 86400
        names = {rt["key"]: rt["name"] for rt in self.devices.values()}
        stations = []
        for dev_id, _rt in self._sorted_stations():
            j = self.station_json(dev_id)
            stations.append(dict(id=j["id"], name=j["name"], path=j["path"], **j["stats"]))
        return {
            "stations": stations,
            "topArtists30Days": [{"artist": a, "plays": n} for a, n in self.store.top_artists(month, 25)],
            "topSongs30Days": [{"artist": a, "title": t, "plays": n} for a, t, n in self.store.top_songs(month, 25)],
            "recentlyHeard": [{"station": names.get(st, st), "stationId": st, "artist": a, "title": t,
                               "playedAt": rc.local_string(ts)} for st, a, t, ts in self.store.recent_plays(50)],
        }

    def _publish_station(self, dev_id):
        data = self.station_json(dev_id)
        if not data:
            return
        fingerprint = json.dumps({k: data[k] for k in ("nowPlaying", "show", "listening", "clients", "name")},
                                 sort_keys=True)
        rt = self.devices.get(dev_id)
        if rt is None or fingerprint == rt.get("last_published"):
            return
        rt["last_published"] = fingerprint
        self.events.publish("station", data)

    # ---- logos ---------------------------------------------------------------------
    def logo_file(self, dev_id):
        """Return (path, content type) of a cached station logo, fetching it if needed."""
        rt = self.devices.get(dev_id)
        if not rt:
            return None
        base = os.path.join(self.data_dir, "logos", re.sub(r"[^A-Za-z0-9_-]", "_", rt["key"]))
        kinds = ((".png", "image/png"), (".jpg", "image/jpeg"), (".svg", "image/svg+xml"), (".webp", "image/webp"))
        for ext, ctype in kinds:
            path = base + ext
            if os.path.exists(path) and time.time() - os.path.getmtime(path) < LOGO_MAX_AGE:
                return path, ctype
        with self.logo_lock:
            provider = self.providers[rt["provider"]]
            urls = provider.logo_urls(rt)
            for attempt in range(2):
                for url in urls:
                    try:
                        resp = rc.requests.get(url, timeout=15, headers={"User-Agent": rc.USER_AGENT})
                    except Exception:
                        continue
                    ctype = (resp.headers.get("Content-Type") or "").split(";")[0].strip()
                    if resp.status_code != 200 or not ctype.startswith("image/"):
                        continue
                    ext = dict((c, e) for e, c in kinds).get(ctype, ".png")
                    for old, _c in kinds:
                        if os.path.exists(base + old):
                            os.remove(base + old)
                    with open(base + ext, "wb") as fh:
                        fh.write(resp.content)
                    return base + ext, ctype
                # The BBC asset version may have moved on: learn it and retry once
                if attempt == 0 and hasattr(provider, "refresh_logo_version") and \
                        provider.refresh_logo_version(rt["code"]):
                    urls = provider.logo_urls(rt)
                    continue
                break
        # Fall back to a stale cached copy rather than nothing
        for ext, ctype in kinds:
            if os.path.exists(base + ext):
                return base + ext, ctype
        self.logger.debug("{}: no logo available".format(rt["name"]))
        return None

    # ---- Bonjour -------------------------------------------------------------------
    def _start_bonjour(self):
        if not self.pluginPrefs.get("advertiseBonjour", True) or self.bonjour:
            return
        dns_sd = shutil.which("dns-sd") or "/usr/bin/dns-sd"
        if not os.path.exists(dns_sd):
            return
        try:
            self.bonjour = subprocess.Popen(
                [dns_sd, "-R", "Radio Proxy on {}".format(self._host().split(".")[0]), "_radioproxy._tcp",
                 "local", str(self._port()), "api=/api", "version={}".format(API_VERSION)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.logger.debug("Advertising _radioproxy._tcp on port {}".format(self._port()))
        except OSError as exc:
            self.logger.debug("Bonjour advertising unavailable: {}".format(exc))
            self.bonjour = None

    def _stop_bonjour(self):
        if self.bonjour:
            try:
                self.bonjour.terminate()
                self.bonjour.wait(timeout=3)
            except Exception:
                pass
            self.bonjour = None

    # ---- HTTP content --------------------------------------------------------------
    def render_m3u(self, remote=False):
        lines = ["#EXTM3U"]
        for _dev_id, rt in self._sorted_stations():
            url = self.remote_url(rt["path"]) if remote else self.local_url(rt["path"])
            if url:
                lines.append("#EXTINF:-1,{}".format(rt["name"]))
                lines.append(url)
        return "\n".join(lines) + "\n"

    def render_status(self):
        out = {}
        for dev_id, rt in self._sorted_stations():
            out[rt["path"]] = {
                "name": rt["name"], "provider": rt["provider"], "code": rt["code"], "mode": rt["mode"],
                "listening": rt["listening"], "clients": self.clients.get(dev_id, 0),
                "nowPlaying": rt.get("now_playing", ""), "show": rt.get("show_title", ""),
            }
        return json.dumps(out, indent=2)

    def render_index(self, remote=False):
        prefix = "/" + self.remote_token() if remote else ""
        rows = []
        for dev_id, rt in self._sorted_stations():
            rows.append("<tr><td><a href='{x}/{p}'>{n}</a></td><td>{pr}</td><td>{np}</td><td>{s}</td>"
                        "<td>{c}</td></tr>".format(
                            x=escape(prefix), p=escape(rt["path"]), n=escape(rt["name"]),
                            pr=escape(self.providers[rt["provider"]].label),
                            np=escape(rt.get("now_playing") or ""), s=escape(rt.get("show_title") or ""),
                            c=self.clients.get(dev_id, 0)))
        return ("<!doctype html><html><head><meta charset='utf-8'><title>Radio Proxy</title>"
                "<meta name='viewport' content='width=device-width, initial-scale=1'>"
                "<style>body{{font-family:-apple-system,sans-serif;margin:2em}}td,th{{padding:.3em .8em;"
                "text-align:left}}</style></head><body><h1>Radio Proxy</h1>"
                "<p><a href='{0}/playlist.m3u'>playlist.m3u</a> · <a href='{0}/status.json'>status.json</a></p>"
                "<table><tr><th>Station</th><th>Source</th><th>Now playing</th><th>Show</th><th>Players</th></tr>"
                "{1}</table></body></html>".format(escape(prefix), "".join(rows)))
