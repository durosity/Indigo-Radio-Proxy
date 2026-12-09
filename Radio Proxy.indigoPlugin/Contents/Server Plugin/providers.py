# -*- coding: utf-8 -*-
"""
Radio Proxy - station providers.
Copyright (c) 2026 Durosity. MIT License.

Each provider knows how to list its stations, build a playable upstream URL for
one, and fetch now-playing / show information, normalised to a common dict:

    {"artist", "title", "track_id", "start_ts", "duration", "artwork",
     "show_title", "show_desc", "show_start_ts", "show_id", "show_end_ts"}
"""

import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import requests

import base64
import socket

from radio_core import USER_AGENT, SimpleWebSocket, WebSocketClosed, msgpack_unpack


def _parse_local(ts):
    """'YYYY-MM-DD HH:MM:SS' in UK local time -> epoch."""
    if not ts:
        return None
    try:
        return time.mktime(time.strptime(ts, "%Y-%m-%d %H:%M:%S"))
    except (ValueError, TypeError, OverflowError):
        return None


def _parse_iso(ts):
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


# ======================================================================================
# Rayo (Bauer Media)
# ======================================================================================

class RayoProvider:
    key = "rayo"
    label = "Rayo"
    device_type = "rayoStation"

    API_BASE = "https://listenapi.planetradio.co.uk/api9.2"
    REFERER = "https://www.hellorayo.co.uk/"
    PLAYER_ID = "BMUK_inpage_html5"
    CATALOGUE_TTL = 6 * 3600
    # Between songs the feed shows no track, and a new song appears ~15-30s after it starts.
    # During such a gap, check often so the next song is picked up promptly.
    GAP_LISTENING_EVERY = 10    # while you're listening to the station
    GAP_IDLE_EVERY = 20         # otherwise, for the first GAP_IDLE_WINDOW seconds of a gap
    GAP_IDLE_WINDOW = 360

    STREAM_PREFS = {
        "prem_hq_aac": (True, "adts", "hq"),
        "prem_lq_aac": (True, "adts", "lq"),
        "free_hq_aac": (False, "adts", "hq"),
        "free_hq_mp3": (False, "mp3", "hq"),
        "free_lq_aac": (False, "adts", "lq"),
        "free_lq_mp3": (False, "mp3", "lq"),
    }

    def __init__(self, plugin):
        self.plugin = plugin
        self.logger = plugin.logger
        self.lock = threading.Lock()
        self.stations = {}      # code -> catalogue entry (brands only)
        self.splits = {}        # split code -> (brand code, name)
        self.catalogue_ts = 0
        self.poll_failing = False
        self.gap_since = {}     # station code -> when its current gap (no song) began

    # ---- HTTP ----------------------------------------------------------------------
    def _get_json(self, path, timeout=20):
        resp = requests.get("{}/{}".format(self.API_BASE, path), timeout=timeout,
                            headers={"User-Agent": USER_AGENT, "Referer": self.REFERER,
                                     "Accept": "application/json"})
        resp.raise_for_status()
        return resp.json()

    # ---- catalogue -----------------------------------------------------------------
    def load_catalogue(self, force=False):
        with self.lock:
            if not force and self.stations and time.time() - self.catalogue_ts < self.CATALOGUE_TTL:
                return True
            try:
                data = self._get_json("stations/GB", timeout=30)
            except Exception as exc:
                self.logger.warning("Rayo: could not load station list: {}".format(exc))
                return bool(self.stations)
            stations, splits = {}, {}
            for s in data:
                code = s.get("stationCode")
                if not code:
                    continue
                stations[code] = s
                for sp in s.get("stationSplits") or []:
                    if isinstance(sp, dict) and sp.get("stationCode") and sp["stationCode"] != code:
                        splits[sp["stationCode"]] = (code, sp.get("stationName") or sp["stationCode"])
            self.stations, self.splits, self.catalogue_ts = stations, splits, time.time()
            self.logger.debug("Rayo: {} stations, {} regional variants".format(len(stations), len(splits)))
            return True

    def station_list(self, include_variants=False):
        """[(code, name, brand)] sorted by name."""
        self.load_catalogue()
        items = [(c, s.get("stationName") or c, c) for c, s in self.stations.items()]
        if include_variants:
            items += [(c, name, brand) for c, (brand, name) in self.splits.items()]
        return sorted(items, key=lambda x: x[1].lower())

    def brand_menu(self):
        return [(c, n) for c, n, _b in self.station_list()]

    def region_menu(self, brand):
        self.load_catalogue()
        if brand not in self.stations:
            return [("_none", "Choose a station first")]
        options = [(brand, self.stations[brand].get("stationName") or brand)]
        options += sorted([(c, n) for c, (b, n) in self.splits.items() if b == brand],
                          key=lambda x: x[1].lower())
        return options

    def logo_urls(self, rt):
        self.load_catalogue()
        brand = self.splits.get(rt["code"], (rt["code"],))[0]
        entry = self.stations.get(rt["code"]) or self.stations.get(brand) or {}
        url = entry.get("stationListenBarLogo")
        return [url] if url else []

    def station_name(self, code):
        self.load_catalogue()
        if code in self.stations:
            return self.stations[code].get("stationName") or code
        if code in self.splits:
            return self.splits[code][1]
        return code

    # ---- streams -------------------------------------------------------------------
    def _pick(self, streams, pref):
        premium, stype, quality = self.STREAM_PREFS.get(pref, self.STREAM_PREFS["prem_hq_aac"])

        def candidates(prem, typ):
            return [s for s in streams if s.get("streamUrl")
                    and bool(s.get("streamPremium")) == prem and s.get("streamType") == typ]

        found = candidates(premium, stype)
        if not found and premium:
            found = candidates(False, stype)
        if not found:
            found = candidates(premium, "adts") or candidates(False, "adts")
        if not found:
            return None
        same = [s for s in found if (s.get("streamQuality") or "hq") == quality]
        return (same or found)[0]

    def resolve_stream(self, rt):
        """Fill rt['stream_base'], rt['stream_label'] and rt['kind']. Returns True on success."""
        code = rt["code"]
        self.load_catalogue()
        entry = self.stations.get(code)
        streams = (entry or {}).get("stationStreams")
        name = (entry or {}).get("stationName")
        if not streams:
            try:
                data = self._get_json("initweb/{}".format(code), timeout=30)
                streams, name = data.get("stationStreams") or [], data.get("stationName") or name
            except Exception as exc:
                self.logger.warning("Rayo: could not fetch streams for {}: {}".format(code, exc))
                return False
        chosen = self._pick(streams, rt["pref"])
        if not chosen:
            return False
        premium = bool(chosen.get("streamPremium"))
        rt["stream_base"] = chosen["streamUrl"]
        rt["kind"] = "icy"
        rt["content_type"] = "audio/mpeg" if chosen.get("streamType") == "mp3" else "audio/aac"
        rt["stream_label"] = "{} {} {}k".format("Premium" if premium else "Free",
                                                "MP3" if chosen.get("streamType") == "mp3" else "AAC",
                                                chosen.get("streamBitRate") or "?")
        rt["name"] = name or self.station_name(code)
        return True

    def upstream_url(self, rt):
        listener_id = self.plugin.listener_id()
        parts = urlsplit(rt["stream_base"])
        drop = {"aw_0_1st.skey", "aw_0_1st.playerid", "region", "aw_0_req.gdpr", "listenerid",
                "aw_0_1st.bauer_listenerid", "user_id", "aw_0_1st.bauer_user_id", "aw_0_1st.bauer_loggedin"}
        params = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k not in drop]
        if listener_id:
            params += [("listenerid", listener_id), ("aw_0_1st.bauer_listenerid", listener_id)]
        params += [("aw_0_1st.playerid", self.PLAYER_ID), ("aw_0_1st.skey", str(int(time.time())))]
        if listener_id:
            params += [("aw_0_1st.bauer_loggedin", "true"), ("user_id", listener_id),
                       ("aw_0_1st.bauer_user_id", listener_id)]
        params += [("region", "GB"), ("aw_0_req.gdpr", "false")]
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params, safe="._"), ""))

    def request_headers(self):
        return {"User-Agent": USER_AGENT, "Referer": self.REFERER, "Accept": "*/*",
                "Accept-Encoding": "identity"}

    # ---- in-stream metadata ----------------------------------------------------------
    # Rayo streams carry StreamTitle='<title> - <artist>' and StreamUrl='.../eventdata/<id>',
    # changing exactly when the song changes in the audio.
    def parse_inband(self, fields):
        stream_title = (fields.get("StreamTitle") or "").strip()
        event_url = (fields.get("StreamUrl") or "").strip()
        if not stream_title and not event_url:
            return None
        title, artist = (stream_title.rsplit(" - ", 1) + [""])[:2] if " - " in stream_title else (stream_title, "")
        return {"key": event_url or stream_title, "artist": artist.strip(), "title": title.strip(),
                "event_url": event_url if "/eventdata/" in event_url else ""}

    def enrich_inband(self, parsed):
        """Fetch the event record for clean details. Returns a song dict, or None to use parsed."""
        if not parsed.get("event_url"):
            return None
        try:
            resp = requests.get(parsed["event_url"], timeout=10,
                                headers={"User-Agent": USER_AGENT, "Referer": self.REFERER, "Accept": "application/json"})
            resp.raise_for_status()
            ev = resp.json()
        except Exception as exc:
            self.logger.debug("Rayo: event details unavailable: {}".format(exc))
            return None
        if (ev.get("eventType") or "").lower() != "song":
            return {"artist": "", "title": "", "track_id": ev.get("eventId"), "start_ts": None,
                    "duration": 0, "artwork": ""}
        return {
            "artist": (ev.get("eventSongArtist") or parsed["artist"]).strip(),
            "title": (ev.get("eventSongTitle") or parsed["title"]).strip(),
            "track_id": ev.get("eventId"),
            "start_ts": _parse_local(ev.get("eventStart")),
            "duration": int(ev.get("eventDuration") or 0),
            "artwork": ev.get("eventImageUrl") or "",
        }

    # ---- now playing ---------------------------------------------------------------
    def poll(self, rts):
        """Poll all Rayo stations in one call. Returns {dev_id: info} and the next poll time."""
        now = time.time()
        try:
            data = self._get_json("stations_nowplaying/GB", timeout=20)
        except Exception as exc:
            if not self.poll_failing:
                self.logger.warning("Rayo: now-playing update failed: {}".format(exc))
            self.poll_failing = True
            return {}, now + 60
        if self.poll_failing:
            self.logger.info("Rayo: now-playing updates restored")
        self.poll_failing = False

        by_code = {e.get("stationCode"): e for e in data if isinstance(e, dict)}
        results, due = {}, []
        for dev_id, rt in rts.items():
            brand = self.splits.get(rt["code"], (rt["code"],))[0]
            entry = by_code.get(rt["code"]) or by_code.get(brand)
            if not entry:
                continue
            np_ = entry.get("stationNowPlaying") or {}
            oa = entry.get("stationOnAir") or {}
            start_ts = _parse_local(np_.get("nowPlayingTime"))
            duration = int(np_.get("nowPlayingDuration") or 0)
            show_start = _parse_local(oa.get("episodeStart"))
            show_dur = int(oa.get("episodeDuration") or 0)
            info = {
                "artist": (np_.get("nowPlayingArtist") or "").strip(),
                "title": (np_.get("nowPlayingTrack") or "").strip(),
                "track_id": np_.get("nowPlayingTrackId"),
                "start_ts": start_ts,
                "duration": duration,
                "artwork": np_.get("nowPlayingImage") or "",
                "show_title": (oa.get("episodeTitle") or "").strip(),
                "show_desc": (oa.get("episodeDescription") or "").strip(),
                "show_start_ts": show_start,
                "show_id": oa.get("showId"),
                "show_end_ts": show_start + show_dur if show_start and show_dur else None,
            }
            results[dev_id] = info
            end = start_ts + duration if start_ts and duration else None
            if end and now < end:
                self.gap_since.pop(rt["code"], None)
                due.append(end + 3)
            else:
                since = self.gap_since.setdefault(rt["code"], end or now)
                if rt.get("listening") and not rt.get("inband_conns"):
                    due.append(now + self.GAP_LISTENING_EVERY)
                elif now - since < self.GAP_IDLE_WINDOW:
                    due.append(now + self.GAP_IDLE_EVERY)
            if info["show_end_ts"]:
                due.append(info["show_end_ts"] + 5)
        future = [t for t in due if t > now]
        return results, (min(future) if future else None)


# ======================================================================================
# BBC
# ======================================================================================

class BBCProvider:
    key = "bbc"
    label = "BBC"
    device_type = "bbcStation"

    GIST_RAW = "https://gist.githubusercontent.com/bpsib/67089b959e4fa898af69fea59ad74bc3/raw/BBC-Radio-HLS.m3u"
    RMS = "https://rms.api.bbc.co.uk/v2"
    REFERER = "https://www.bbc.co.uk/sounds"
    SCHEDULE_TTL = 3600
    CATCH_UP_WINDOW = 120
    CATCH_UP_EVERY = 10

    LOGO_VERSION = "3.12.0"
    LOGO_URL = "https://sounds.files.bbci.co.uk/{version}/networks/{network}/blocks-colour_600x600.png"

    BITRATES = [("320000", "320k (UK only)"), ("128000", "128k (UK only)"),
                ("96000", "96k"), ("48000", "48k")]

    def __init__(self, plugin, cache_path):
        self.plugin = plugin
        self.logger = plugin.logger
        self.cache_path = cache_path
        self.lock = threading.Lock()
        self.stations = {}      # service id -> {"name", "url"}
        self.etag = None
        self.fetched_ts = 0
        self.schedules = {}     # service id -> (fetched_ts, [broadcasts])
        self._load_cache()

    # ---- catalogue (gist) ----------------------------------------------------------
    def _load_cache(self):
        try:
            with open(self.cache_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self.stations = data.get("stations") or {}
            self.etag = data.get("etag")
            self.fetched_ts = data.get("fetched", 0)
        except (OSError, ValueError):
            pass

    def _save_cache(self):
        try:
            with open(self.cache_path, "w", encoding="utf-8") as fh:
                json.dump({"stations": self.stations, "etag": self.etag, "fetched": self.fetched_ts},
                          fh, indent=1)
        except OSError as exc:
            self.logger.debug("BBC: could not save station cache: {}".format(exc))

    @staticmethod
    def _clean_name(raw):
        name = re.sub(r"^\s*BBC\s*-\s*", "", raw or "").strip()
        name = re.sub(r"\s*\(UK Only\)\s*$", "", name, flags=re.I)
        if not name.lower().startswith("bbc"):
            name = "BBC " + name
        return name

    @staticmethod
    def parse_m3u(text):
        stations = {}
        for title, url in re.findall(r"#EXTINF:[^,]*,(.*)\r?\n\s*(\S+)", text):
            m = re.search(r"/live/(?:ww|uk)/([a-z0-9_]+)/", url)
            if not m:
                continue
            sid = m.group(1)
            stations[sid] = {"name": BBCProvider._clean_name(title), "url": url.strip(),
                             "uk_only": "-uk-" in url or "/uk/" in url}
        return stations

    def refresh_catalogue(self, force=False):
        """Fetch the gist if it changed. Returns a list of change descriptions."""
        headers = {"User-Agent": USER_AGENT}
        if self.etag and not force and self.stations:
            headers["If-None-Match"] = self.etag
        try:
            resp = requests.get(self.GIST_RAW, headers=headers, timeout=20)
        except requests.RequestException as exc:
            self.logger.warning("BBC: could not check the stream list: {}".format(exc))
            return None
        self.fetched_ts = time.time()
        if resp.status_code == 304:
            self.logger.debug("BBC: stream list unchanged")
            self._save_cache()
            return []
        if resp.status_code != 200:
            self.logger.warning("BBC: stream list returned HTTP {}".format(resp.status_code))
            return None
        new = self.parse_m3u(resp.text)
        if len(new) < 5:
            self.logger.warning("BBC: stream list looked wrong ({} stations) – keeping the old one".format(len(new)))
            return None
        changes = []
        with self.lock:
            for sid, st in new.items():
                old = self.stations.get(sid)
                if old is None:
                    changes.append("added {}".format(st["name"]))
                elif old["url"] != st["url"]:
                    changes.append("updated {}".format(st["name"]))
            for sid in set(self.stations) - set(new):
                changes.append("removed {}".format(self.stations[sid]["name"]))
            self.stations = new
            self.etag = resp.headers.get("ETag")
        self._save_cache()
        return changes

    def station_list(self, include_variants=False):
        return sorted([(sid, s["name"], sid) for sid, s in self.stations.items()], key=lambda x: x[1].lower())

    def brand_menu(self):
        return [(c, n) for c, n, _b in self.station_list()]

    def station_name(self, code):
        return (self.stations.get(code) or {}).get("name", code)

    def logo_urls(self, rt):
        """Candidate logo URLs. Stream ids such as bbc_radio_fourfm map to network bbc_radio_four."""
        sid = rt["code"]
        networks = [sid]
        for suffix in ("_fm", "fm", "_lw", "lw", "_mw", "mw", "_dab", "dab"):
            if sid.endswith(suffix) and sid[:-len(suffix)] not in networks:
                networks.append(sid[:-len(suffix)].rstrip("_"))
        return [self.LOGO_URL.format(version=self.LOGO_VERSION, network=n) for n in networks]

    def refresh_logo_version(self, sid):
        """Learn the current BBC Sounds asset version from a live page."""
        try:
            html = requests.get("https://www.bbc.co.uk/sounds/play/live/{}".format(sid), timeout=15,
                                headers={"User-Agent": USER_AGENT}).text
            m = re.search(r"sounds\.files\.bbci\.co\.uk/(\d+\.\d+\.\d+)/networks/", html)
            if m and m.group(1) != self.LOGO_VERSION:
                self.LOGO_VERSION = m.group(1)
                return True
        except requests.RequestException:
            pass
        return False

    # ---- streams -------------------------------------------------------------------
    def resolve_stream(self, rt):
        st = self.stations.get(rt["code"])
        if not st:
            return False
        rt["stream_base"] = self.build_url(st, rt.get("bbc_region", "uk"), rt.get("bbc_bitrate", "320000"))
        rt["kind"] = "hls"
        rt["content_type"] = "audio/aac"
        region = "uk" if st.get("uk_only") else rt.get("bbc_region", "uk")
        bitrate = int(re.search(r"audio%3d(\d+)", rt["stream_base"]).group(1)) // 1000
        rt["stream_label"] = "HLS AAC {}k ({})".format(bitrate, region.upper())
        rt["name"] = st["name"]
        return True

    @staticmethod
    def build_url(st, region, bitrate):
        url = st["url"]
        if st.get("uk_only"):
            region = "uk"
        if region == "uk":
            url = url.replace("-ww-", "-uk-").replace("/ww/", "/uk/")
        else:
            url = url.replace("-uk-", "-ww-").replace("/uk/", "/ww/")
            if int(bitrate) > 96000:
                bitrate = "96000"
        return re.sub(r"audio%3d\d+", "audio%3d{}".format(bitrate), url)

    def upstream_url(self, rt):
        return rt["stream_base"]

    def request_headers(self):
        return {"User-Agent": USER_AGENT, "Referer": self.REFERER, "Accept": "*/*"}

    # ---- now playing ---------------------------------------------------------------
    def _rms(self, path, timeout=15):
        resp = requests.get("{}/{}".format(self.RMS, path), timeout=timeout,
                            headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        resp.raise_for_status()
        return resp.json()

    def _current_broadcast(self, sid):
        now = time.time()
        cached = self.schedules.get(sid)
        items = cached[1] if cached else []
        current = next((b for b in items if b["start"] <= now < b["end"]), None)
        if current is None or now - cached[0] > self.SCHEDULE_TTL:
            try:
                data = self._rms("broadcasts/poll/{}".format(sid))
                items = []
                for b in data.get("data") or []:
                    start, end = _parse_iso(b.get("start")), _parse_iso(b.get("end"))
                    if start and end:
                        titles = b.get("titles") or {}
                        items.append({"start": start, "end": end, "id": b.get("id"),
                                      "title": (titles.get("primary") or "").strip(),
                                      "subtitle": (titles.get("secondary") or "").strip(),
                                      "desc": ((b.get("synopses") or {}).get("short") or "").strip()})
                self.schedules[sid] = (now, items)
                current = next((b for b in items if b["start"] <= now < b["end"]), None)
            except Exception as exc:
                self.logger.debug("BBC: schedule for {} unavailable: {}".format(sid, exc))
        return current

    def poll_one(self, rt):
        """Fetch now playing for one BBC station. Returns (info or None, next due time or None)."""
        sid = rt["code"]
        show = self._current_broadcast(sid)
        info = {"artist": "", "title": "", "track_id": None, "start_ts": None, "duration": 0,
                "artwork": "", "show_title": "", "show_desc": "", "show_start_ts": None,
                "show_id": None, "show_end_ts": None}
        if show:
            info.update({"show_title": show["title"], "show_desc": show["desc"] or show["subtitle"],
                         "show_start_ts": show["start"], "show_id": show["id"], "show_end_ts": show["end"]})
        due = []
        try:
            data = self._rms("services/{}/segments/latest?experience=domestic&offset=0&limit=1".format(sid))
        except Exception as exc:
            self.logger.debug("BBC: now playing for {} unavailable: {}".format(sid, exc))
            return (info if show else None), None
        seg = (data.get("data") or [None])[0]
        now = time.time()
        if seg and seg.get("segment_type") == "music":
            offset = seg.get("offset") or {}
            titles = seg.get("titles") or {}
            base = show["start"] if show else None
            start_ts = base + offset["start"] if base is not None and offset.get("start") is not None else None
            end_ts = base + offset["end"] if base is not None and offset.get("end") is not None else None
            if end_ts and end_ts <= now < end_ts + self.CATCH_UP_WINDOW:
                due.append(now + self.CATCH_UP_EVERY)
            if offset.get("now_playing") or (end_ts and end_ts > now):
                info.update({
                    "artist": (titles.get("primary") or "").strip(),
                    "title": (titles.get("secondary") or "").strip(),
                    "track_id": seg.get("id"),
                    "start_ts": start_ts or time.time(),
                    "duration": int(end_ts - start_ts) if start_ts and end_ts else 0,
                    "artwork": (seg.get("image_url") or "").replace("{recipe}", "400x400"),
                })
                if end_ts and end_ts > now:
                    due.append(end_ts + 3)
        if show:
            due.append(show["end"] + 5)
        future = [t for t in due if t > time.time()]
        return info, (min(future) if future else None)


# ======================================================================================
# Global (Heart, Capital, Smooth, LBC, Classic FM, Radio X, Gold ...)
# ======================================================================================

class GlobalProvider:
    key = "global"
    label = "Global"
    device_type = "globalStation"

    SITE = "https://www.globalplayer.com"
    SITEMAP = "https://www.globalplayer.com/sitemaps/sitemap_radio.xml"
    WS_HOST = "metadata.musicradio.com"
    WS_PATH = "/v2/now-playing"
    CATALOGUE_TTL = 24 * 3600
    DETAIL_TTL = 7 * 24 * 3600
    NEXT_DATA_RE = re.compile(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S)

    # Local station slugs that need more than title-casing
    SLUG_NAMES = {"uk": "UK", "mc": "", "cymru": "Cymru", "northwest": "North West", "northeast": "North East",
                  "southcoast": "South Coast", "westcountry": "West Country", "eastmidlands": "East Midlands",
                  "westmidlands": "West Midlands", "northoxfordshire": "North Oxfordshire"}

    def __init__(self, plugin, cache_path):
        self.plugin = plugin
        self.logger = plugin.logger
        self.cache_path = cache_path
        self.lock = threading.Lock()
        self.stations = {}      # "brand/slug" -> {"brand", "slug", "name", "herald", "url", "detail_ts"}
        self.brand_names = {}   # brand slug -> brand name
        self.exact_names = {}   # "brand/slug" -> Global's own station name (main stations)
        self.brand_logos = {}   # brand slug -> logo URL
        self.catalogue_ts = 0
        # WebSocket state
        self.subscriptions = set()   # herald ids wanted
        self.subscribed = set()      # herald ids subscribed on the current socket
        self.ws = None
        self.ws_thread = None
        self.on_update = None        # callback(herald_id, info)
        self.track_cache = {}        # track id -> {"artist", "title", "artwork"} from the WebSocket
        self.stop_event = threading.Event()
        self._load_cache()

    # ---- cache ---------------------------------------------------------------------
    def _load_cache(self):
        try:
            with open(self.cache_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self.stations = data.get("stations") or {}
            self.brand_names = data.get("brands") or {}
            self.exact_names = data.get("names") or {}
            self.brand_logos = data.get("logos") or {}
            self.catalogue_ts = data.get("fetched", 0)
        except (OSError, ValueError):
            pass

    def _save_cache(self):
        try:
            with open(self.cache_path, "w", encoding="utf-8") as fh:
                json.dump({"stations": self.stations, "brands": self.brand_names, "names": self.exact_names, "logos": self.brand_logos,
                           "fetched": self.catalogue_ts}, fh, indent=1)
        except OSError as exc:
            self.logger.debug("Global: could not save station cache: {}".format(exc))

    # ---- pages ---------------------------------------------------------------------
    def _page_data(self, brand, slug):
        resp = requests.get("{}/live/{}/{}/".format(self.SITE, brand, slug), timeout=20,
                            headers={"User-Agent": USER_AGENT, "Accept": "text/html"})
        resp.raise_for_status()
        m = self.NEXT_DATA_RE.search(resp.text)
        if not m:
            raise ValueError("page data not found")
        return json.loads(m.group(1))["props"]["pageProps"]

    def _name_for(self, brand, slug):
        base = self.brand_names.get(brand) or brand.title()
        local = self.SLUG_NAMES.get(slug, slug.replace("-", " ").title())
        if not local or base.lower().endswith(local.lower()):
            return base
        return "{} {}".format(base, local)

    # ---- catalogue -----------------------------------------------------------------
    def load_catalogue(self, force=False):
        with self.lock:
            if not force and self.stations and time.time() - self.catalogue_ts < self.CATALOGUE_TTL:
                return True
            try:
                xml = requests.get(self.SITEMAP, timeout=20, headers={"User-Agent": USER_AGENT}).text
                pairs = re.findall(r"<loc>\s*https://www\.globalplayer\.com/live/([a-z0-9\-]+)/([a-z0-9\-]+)/?\s*</loc>", xml)
                if len(pairs) < 20:
                    raise ValueError("only {} stations in sitemap".format(len(pairs)))
                # Brand names come from the brand list embedded in any live page
                brand, slug = pairs[0]
                try:
                    pp = self._page_data(brand, slug)
                    for b in pp.get("brands") or []:
                        if b.get("brandSlug") and b.get("brandName"):
                            self.brand_names[b["brandSlug"]] = b["brandName"]
                        if b.get("brandSlug") and b.get("brandLogo"):
                            self.brand_logos.setdefault(b["brandSlug"], b["brandLogo"])
                        if b.get("brandSlug") and b.get("slug") and b.get("name"):
                            self.exact_names["{}/{}".format(b["brandSlug"], b["slug"])] = b["name"]
                except Exception as exc:
                    self.logger.debug("Global: brand names unavailable: {}".format(exc))
            except Exception as exc:
                self.logger.warning("Global: could not load station list: {}".format(exc))
                return bool(self.stations)
            new = {}
            for brand, slug in pairs:
                key = "{}/{}".format(brand, slug)
                old = self.stations.get(key) or {}
                name = self.exact_names.get(key) or (old.get("name") if old.get("detail_ts") else None) \
                    or self._name_for(brand, slug)
                new[key] = {"brand": brand, "slug": slug, "name": name,
                            "herald": old.get("herald"), "url": old.get("url"), "detail_ts": old.get("detail_ts", 0)}
            self.stations, self.catalogue_ts = new, time.time()
            self._save_cache()
            self.logger.debug("Global: {} stations".format(len(new)))
            return True

    def _brands(self):
        return sorted({s["brand"] for s in self.stations.values()},
                      key=lambda b: (self.brand_names.get(b) or b).lower())

    def station_list(self, include_variants=False):
        """[(code, name, brand)] - national / main stations, or every local station."""
        self.load_catalogue()
        items = []
        for brand in self._brands():
            locals_ = sorted([k for k, s in self.stations.items() if s["brand"] == brand])
            chosen = locals_ if include_variants else [self._main_station(brand, locals_)]
            items += [(k, self.stations[k]["name"], brand) for k in chosen if k]
        return sorted(items, key=lambda x: x[1].lower())

    def _main_station(self, brand, keys):
        listed = [k for k in keys if k in self.exact_names]
        if listed:
            return sorted(listed)[0]
        for pref in ("uk", "london"):
            k = "{}/{}".format(brand, pref)
            if k in keys:
                return k
        return keys[0] if keys else None

    def brand_menu(self):
        self.load_catalogue()
        return [(b, self.brand_names.get(b) or b.title()) for b in self._brands()]

    def region_menu(self, brand):
        self.load_catalogue()
        keys = sorted(k for k, s in self.stations.items() if s["brand"] == brand)
        if not keys:
            return [("_none", "Choose a station first")]
        main = self._main_station(brand, keys)
        return [(main, self.stations[main]["name"])] + sorted(
            [(k, self.stations[k]["name"]) for k in keys if k != main], key=lambda x: x[1].lower())

    def default_code(self, brand):
        keys = [k for k, s in self.stations.items() if s["brand"] == brand]
        return self._main_station(brand, keys) or ""

    def station_name(self, code):
        return (self.stations.get(code) or {}).get("name", code)

    def logo_urls(self, rt):
        self.load_catalogue()
        brand = (self.stations.get(rt["code"]) or {}).get("brand") or rt["code"].split("/")[0]
        url = self.brand_logos.get(brand)
        return [url] if url else []

    # ---- streams -------------------------------------------------------------------
    def _ensure_detail(self, code, force=False):
        st = self.stations.get(code)
        if st is None:
            if "/" not in code:
                return None
            brand, slug = code.split("/", 1)
            st = self.stations[code] = {"brand": brand, "slug": slug, "name": self._name_for(brand, slug),
                                        "herald": None, "url": None, "detail_ts": 0}
        if not force and st.get("url") and time.time() - st.get("detail_ts", 0) < self.DETAIL_TTL:
            return st
        try:
            pp = self._page_data(st["brand"], st["slug"])
        except Exception as exc:
            self.logger.warning("Global: could not read {}: {}".format(st["name"], exc))
            return st if st.get("url") else None
        playable = pp.get("playable") or {}
        free = [p for p in playable.get("playback") or []
                if str(p.get("canUse", "")).strip() == "true" and "format.icecast" in (p.get("flags") or [])]
        if not free:
            free = [p for p in playable.get("playback") or [] if str(p.get("canUse", "")).strip() == "true"]
        if not free:
            self.logger.warning("Global: no free stream for {}".format(st["name"]))
            return None
        st.update({"url": free[0]["url"], "herald": str(playable.get("heraldId") or (pp.get("station") or {}).get("heraldId") or ""),
                   "name": playable.get("title") or st["name"], "detail_ts": time.time()})
        self._save_cache()
        return st

    def resolve_stream(self, rt):
        st = self._ensure_detail(rt["code"], force=True)
        if not st or not st.get("url"):
            return False
        rt["stream_base"] = st["url"]
        rt["kind"] = "icy"
        rt["content_type"] = "audio/aac"
        rt["stream_label"] = "Free AAC (with ads)"
        rt["name"] = st["name"]
        rt["herald"] = st.get("herald")
        if rt["herald"]:
            self.subscribe(rt["herald"])
        return True

    def upstream_url(self, rt):
        return rt["stream_base"]

    def request_headers(self):
        return {"User-Agent": USER_AGENT, "Accept": "*/*", "Accept-Encoding": "identity"}

    # ---- in-stream metadata ----------------------------------------------------------
    # Global streams carry StreamTitle='<artist> - <title>' (sometimes blank) and a
    # base64 MessagePack track_info list; the entry marked status "H" is the track
    # playing now, the "C" entries are queued next.
    @staticmethod
    def _current_track_id(fields):
        raw = fields.get("track_info") or ""
        if not raw:
            return ""
        try:
            items, _ = msgpack_unpack(base64.b64decode(raw))
        except Exception:
            return ""
        if not isinstance(items, list):
            return ""
        current = next((t for t in items if isinstance(t, dict) and t.get("status") == "H"), None)
        if current is None and items and isinstance(items[0], dict):
            current = items[0]
        return str((current or {}).get("id") or "")

    def parse_inband(self, fields):
        stream_title = (fields.get("StreamTitle") or "").strip()
        track_id = self._current_track_id(fields)
        if not stream_title and not track_id:
            return None
        artist, title = (stream_title.split(" - ", 1) + [""])[:2] if " - " in stream_title else ("", stream_title)
        cached = self.track_cache.get(track_id) or {}
        return {"key": track_id or stream_title, "track_id": track_id,
                "artist": artist.strip() or cached.get("artist", ""),
                "title": title.strip() or cached.get("title", "")}

    def enrich_inband(self, parsed):
        cached = self.track_cache.get(parsed.get("track_id") or "") or {}
        if not (parsed.get("artist") or cached):
            return None
        return {"artist": parsed.get("artist") or cached.get("artist", ""),
                "title": parsed.get("title") or cached.get("title", ""),
                "track_id": parsed.get("track_id") or None, "start_ts": time.time(), "duration": 0,
                "artwork": cached.get("artwork", "")}

    # ---- now playing (WebSocket push) ----------------------------------------------
    def subscribe(self, herald):
        with self.lock:
            self.subscriptions.add(str(herald))
        self._kick()

    def unsubscribe(self, herald):
        with self.lock:
            self.subscriptions.discard(str(herald))

    def _kick(self):
        if self.ws_thread is None or not self.ws_thread.is_alive():
            self.stop_event.clear()
            self.ws_thread = threading.Thread(target=self._ws_loop, name="RadioProxyGlobalWS", daemon=True)
            self.ws_thread.start()
        elif self.ws is not None:
            self._sync_subscriptions()

    def _sync_subscriptions(self):
        with self.lock:
            wanted = set(self.subscriptions)
        ws = self.ws
        if ws is None:
            return
        actions = [{"type": "subscribe", "service": h} for h in sorted(wanted - self.subscribed)]
        actions += [{"type": "unsubscribe", "service": h} for h in sorted(self.subscribed - wanted)]
        if actions:
            try:
                ws.send_json({"actions": actions})
                self.subscribed = wanted
            except Exception as exc:
                self.logger.debug("Global: subscription update failed: {}".format(exc))

    def stop(self):
        self.stop_event.set()
        if self.ws:
            self.ws.close()

    def _ws_loop(self):
        backoff = 5
        while not self.stop_event.is_set():
            with self.lock:
                if not self.subscriptions:
                    pass
            if not self.subscriptions:
                self.stop_event.wait(5)
                continue
            try:
                self.ws = SimpleWebSocket(self.WS_HOST, self.WS_PATH, origin=self.SITE)
                self.subscribed = set()
                self._sync_subscriptions()
                self.ws.settimeout(30)
                self.logger.debug("Global: now-playing feed connected ({} stations)".format(len(self.subscribed)))
                backoff = 5
                last_ping = time.time()
                while not self.stop_event.is_set():
                    try:
                        text = self.ws.recv_text()
                    except socket.timeout:
                        text = None
                    if time.time() - last_ping > 25:
                        self.ws.ping()
                        last_ping = time.time()
                    with self.lock:
                        changed = self.subscriptions != self.subscribed
                    if changed:
                        self._sync_subscriptions()
                    if text:
                        self._handle(text)
            except (WebSocketClosed, OSError, ValueError) as exc:
                if not self.stop_event.is_set():
                    self.logger.debug("Global: now-playing feed dropped ({}), reconnecting in {}s".format(exc, backoff))
            finally:
                if self.ws:
                    self.ws.close()
                self.ws = None
            self.stop_event.wait(backoff)
            backoff = min(backoff * 2, 120)

    def _handle(self, text):
        try:
            msg = json.loads(text)
        except ValueError:
            return
        herald = str(msg.get("service") or "")
        if not herald or self.on_update is None:
            return
        np_ = msg.get("now_playing") or {}
        show = msg.get("current_show") or {}
        is_track = np_.get("type") == "track"
        if is_track and np_.get("id"):
            self.track_cache[str(np_["id"])] = {"artist": (np_.get("artist") or "").strip(),
                                                 "title": (np_.get("title") or "").strip(),
                                                 "artwork": np_.get("artwork") or ""}
            if len(self.track_cache) > 500:
                for old in list(self.track_cache)[:100]:
                    self.track_cache.pop(old, None)
        info = {
            "artist": (np_.get("artist") or "").strip() if is_track else "",
            "title": (np_.get("title") or "").strip() if is_track else "",
            "track_id": np_.get("id") if is_track else None,
            "start_ts": None,
            "duration": 0,
            "artwork": (np_.get("artwork") or "") if is_track else "",
            "show_title": (show.get("name") or "").strip(),
            "show_desc": (show.get("schedule") or "").strip(),
            "show_start_ts": _parse_iso(show.get("start")),
            "show_id": show.get("id"),
            "show_end_ts": _parse_iso(show.get("finish")),
        }
        self.on_update(herald, info)
