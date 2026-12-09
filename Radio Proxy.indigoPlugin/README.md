# Radio Proxy – Indigo Plugin

Play Global, Rayo (Bauer Media) and BBC radio stations in Triode or any internet radio player through fixed local URLs that never expire. The plugin also tracks how much you listen and which songs you hear.

## Providers

**Global** (Heart, Capital, Smooth, LBC, Classic FM, Radio X and Gold: 40 stations, or 146 including local variants)

- The station list comes from Global Player's sitemap, and each station's free stream is read from its Global Player page.
- These streams don't expire, but they do carry adverts. The HD and ad-free streams need a Global Player login or subscription, so they aren't used.
- Now playing and show information are pushed live over Global's metadata WebSocket, so there's no polling.
- Global's own streams carry blank song titles. In proxy mode the plugin injects the real titles, so your player shows what's playing.

**Rayo** (Greatest Hits Radio, Absolute, Magic, KISS, Planet Rock, Hits Radio and the rest, including regional variants)

Rayo stream URLs carry a timestamp key that expires after roughly 6–8 hours. The plugin stamps a fresh key on every connection. While you're listening, song titles come from the stream itself, in sync with the music, with artwork and timings from Rayo's event records. For other stations, now playing comes from Bauer's listen API, with one call covering every station.

**BBC** (national, nations and local stations)

Stream addresses come from the community-maintained list at https://gist.github.com/bpsib/67089b959e4fa898af69fea59ad74bc3:

- The list is re-checked every 12 hours, with a conditional request so it's only downloaded when it has changed. Changed URLs are picked up automatically.
- A cached copy is kept, so stations still work if GitHub is unreachable.
- BBC streams are HLS. In proxy mode the plugin converts them into one continuous AAC stream, so they behave like any other station.
- Now playing and show information come from the BBC's public RMS API.
- UK streams go up to 320k. Worldwide streams are limited to 96k, and some sport is replaced.

## Setup

1. Install the plugin. The default port is **8780**.
2. Use **Plugins → Radio Proxy → Create Station Devices…** to create a device for every Global, Rayo and/or BBC station. You choose a naming pattern, folder, stream quality and URL style, then delete the devices you don't want. You can also create stations one at a time as **Global Station**, **Rayo Station** or **BBC Station** devices.
3. Use **Show Station URLs**, or open `http://<your-mac>.local:8780/playlist.m3u`, to add the stations to Triode.

## Delivery modes

- **Proxy** (the default): the plugin relays the audio. This gives exact listening-time tracking, ICY song titles in your player, and automatic upstream reconnects.
- **Redirect**: the plugin sends the player straight to the live stream. It's lighter, but there's no listening tracking.

## Remote listening (Cloudflare Tunnel)

1. Point a tunnel public hostname at `http://host.docker.internal:8780` (or `localhost:8780` if cloudflared runs natively).
2. Players can't complete a Cloudflare Access login. If an Access application covers that hostname, add a **Bypass** policy for it.
3. Enable **Remote access** in Plugin Config and set the public base URL. A random access token is generated for you.

Tunnel requests without the token get a 404. LAN requests never need it.

## App API

JSON endpoints for apps such as a custom radio player. Through a Cloudflare Tunnel they need the same token prefix as the streams (`https://radio.example.com/<token>/api/...`). On the LAN they're open.

| Endpoint | Returns |
|---|---|
| `GET /api` | Plugin version, API version, station count |
| `GET /api/stations.json` | Every station with `id`, `name`, `provider`, `path`, `stream` (relative), `contentType`, `streamType`, `logo`, `aliases`, `group` (Indigo folder), `listening`, `clients`, `nowPlaying` (artist, title, text, artwork, started, duration), `show` (title, description, start, end) and `stats` |
| `GET /api/nowplaying/<path>` | One station, in the same format |
| `GET /api/events` | Server-Sent Events: a `snapshot` of all stations on connect, then a `station` event whenever a station's now playing, show or listening state changes, and `stations` when stations are added or removed. A keepalive is sent every 15 seconds. |
| `GET /api/logo/<path>` | The station logo, cached by the plugin for 7 days |
| `GET /api/stats.json` | Minutes per station, top artists and songs for the last 30 days, and the 50 most recently heard songs |

The plugin also advertises itself over Bonjour as `_radioproxy._tcp`, with TXT `api=/api`. Each device has an **Other names** field (e.g. "GHR, Greatest Hits") for apps to use with Siri.

## Device states

| State | Contents |
|---|---|
| Sensor on/off | Whether you're listening; the display text shows the current song |
| `nowPlaying`, `nowPlayingArtist`, `nowPlayingTitle`, `nowPlayingArtwork`, `nowPlayingStarted`, `nowPlayingDuration` | Current song |
| `showTitle`, `showDescription`, `showStart` | Current show |
| `minutesToday`, `minutesWeek`, `minutesTotal`, `songsHeardToday`, `lastListened` | Listening stats, kept per station (weeks start on Monday) |
| `provider`, `stationCode`, `stationName`, `streamType`, `streamUrl`, `localUrl`, `remoteUrl`, `clients`, `status` | Station and connection details |

Listening history follows the station rather than the device, so deleting and recreating a device keeps its stats.

## Triggers

- Song Changed
- Artist or Song Playing
- Show Changed
- Listening Started
- Listening Stopped

## Upgrading from Rayo Radio

Radio Proxy is a new plugin with its own ID.

1. Disable and remove Rayo Radio. The two plugins can't share a port.
2. On first start, Radio Proxy imports Rayo Radio's listening history automatically.
3. Re-enter your remote settings, copying the old access token if you want existing remote URLs to keep working.
4. Recreate your devices. Set a device's local path to match its old one (e.g. `ghr`) to keep the same URLs.

## Licence

MIT. This is an unofficial plugin, not affiliated with Global, Bauer Media, Rayo or the BBC.
