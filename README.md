# Radio Proxy for Indigo

An [Indigo](https://www.indigodomo.com) plugin that serves UK radio stations from **Global**, **Rayo** (Bauer Media) and the **BBC** at fixed local URLs that never expire. Use them in Triode or any other internet radio player.

The plugin also tracks how long you listen and which songs you hear. It adds real song titles to streams that don't carry them, fires Indigo triggers when songs, shows or listening change, and provides a JSON / live-events API for apps.

## Why

Broadcasters' own stream addresses don't sit well in third-party players:

- **Rayo** stream URLs carry a timestamp key that expires after about 6–8 hours, so a saved station stops working the same day.
- **BBC** stream addresses change from time to time, and the streams are HLS.
- **Global** streams carry no song titles, so players show nothing.

Radio Proxy gives each station one permanent address, such as `http://yourmac.local:8780/greatest-hits-radio`, and deals with all of that behind the scenes.

## Features

- **Global:** Heart, Capital, Smooth, LBC, Classic FM, Radio X and Gold. That's 40 stations, or 146 including local stations.
  - The station list comes from Global Player's sitemap, and each station's free stream is read from its Global Player page.
  - Now playing and show information are pushed live over Global's metadata WebSocket.
  - Song titles are injected into the stream, so Triode and other players show what's playing.
- **Rayo:** Greatest Hits Radio, Absolute, Magic, KISS, Planet Rock, Hits Radio and more, including about 100 regional variants.
  - A fresh stream key is stamped on every connection.
  - Premium (ad-free) streams are supported, with an optional listener ID.
  - Song titles come from the stream itself while you're listening, so they stay in sync with the music.
- **BBC:** national, nations and local stations.
  - Stream addresses come from a [community-maintained list](https://gist.github.com/bpsib/67089b959e4fa898af69fea59ad74bc3), re-checked every 12 hours so changes are picked up automatically.
  - UK streams go up to 320k.
  - HLS is converted into one continuous AAC stream.
- **Delivery modes:** proxy (the default) or redirect, chosen per station.
- **Listening history**, kept per station: minutes today, this week and all time, plus songs heard. History survives deleting and recreating a device.
- **Triggers:** Song Changed, Artist or Song Playing, Show Changed, Listening Started, Listening Stopped.
- **Create Station Devices…** builds devices for every station in one go, with a naming pattern, folder and quality options.
- **Remote listening** through a Cloudflare Tunnel, protected by an access token.
- **App API** (JSON plus Server-Sent Events) and Bonjour advertising.

## Requirements

- Indigo 2022.1 or later (Python 3 plugin API)
- macOS on the Indigo server
- Rayo Premium if you want Rayo's ad-free streams. Free streams work without it.

## Installation

1. Download `Radio Proxy.indigoPlugin.zip` from the [latest release](../../releases/latest).
2. Unzip it and double-click **Radio Proxy.indigoPlugin**.
3. In **Plugins → Radio Proxy → Configure…**, check the HTTP port (default **8780**).
4. Use **Plugins → Radio Proxy → Create Station Devices…**, then delete the stations you don't want. You can also create **Global Station**, **Rayo Station** or **BBC Station** devices one at a time.
5. Use **Show Station URLs**, or open `http://<your-mac>.local:8780/playlist.m3u`, to add the stations to your player.

## Delivery modes

| Mode | What it does |
|---|---|
| **Proxy** (default) | The plugin relays the audio. You get exact listening-time tracking, song titles in your player and automatic upstream reconnects. BBC HLS is converted to continuous AAC. |
| **Redirect** | The plugin sends the player straight to a freshly built stream URL. It's lighter, but there's no listening tracking. |

## Remote listening (Cloudflare Tunnel)

1. Add a public hostname to your tunnel, e.g. `radio.example.com`, pointing at `http://host.docker.internal:8780` (if cloudflared runs in Docker) or `http://localhost:8780`.
2. Players can't complete a Cloudflare Access login, so if an Access application covers that hostname, give it a **Bypass** policy.
3. In Plugin Config, tick **Remote access** and enter the public base URL. A random access token is generated for you.
4. Use **Show Station URLs** to get each station's remote address: `https://radio.example.com/<token>/<station>`.

Requests that arrive through the tunnel without the token get a 404. Requests on your LAN never need it. If a URL ever leaks, use **Generate New Remote Access Token**.

## Device states

| State | Contents |
|---|---|
| Sensor on/off | Whether you're listening; the display text shows the current song |
| `nowPlaying`, `nowPlayingArtist`, `nowPlayingTitle`, `nowPlayingArtwork`, `nowPlayingStarted`, `nowPlayingDuration` | Current song |
| `showTitle`, `showDescription`, `showStart` | Current show |
| `minutesToday`, `minutesWeek`, `minutesTotal`, `songsHeardToday`, `lastListened` | Listening stats (weeks start on Monday) |
| `provider`, `stationCode`, `stationName`, `streamType`, `streamUrl`, `localUrl`, `remoteUrl`, `clients`, `status` | Station and connection details |

## App API

These endpoints follow the same token rule as the streams.

| Endpoint | Returns |
|---|---|
| `GET /api` | Plugin and API version |
| `GET /api/stations.json` | Every station with its stream path, logo, aliases, Indigo folder, now playing, show and stats |
| `GET /api/nowplaying/<path>` | One station, in the same format |
| `GET /api/events` | Server-Sent Events: a `snapshot` on connect, then `station` and `stations` events as things change |
| `GET /api/logo/<path>` | The station logo, cached for 7 days |
| `GET /api/stats.json` | Minutes per station, top artists and songs for the last 30 days, and recently heard songs |

The plugin advertises itself over Bonjour as `_radioproxy._tcp`. Each device has an **Other names** field (e.g. "GHR") for apps to use with Siri.

## Notes

- **Global:** the free streams carry adverts. The HD and ad-free (Global Plus) streams need a Global Player login or subscription and aren't supported yet.
- **BBC local radio:** local stations join BBC Radio 5 Live overnight on weekdays (1am–6am). That's the real broadcast, not a bug.
- **Song titles and timing:** while you're listening through the proxy, Rayo and Global titles come from the stream itself, so they change at the same moment as the music. For stations nobody is listening to, now playing comes from the broadcasters' feeds, which can lag by 15–30 seconds (Rayo). BBC streams carry no titles, so BBC now playing always comes from the BBC's API.
- **Port:** the default port is 8780. Change it in Plugin Config if something else on your Mac already uses it.

## Licence

[MIT](LICENSE).

Radio Proxy is an unofficial plugin. It isn't affiliated with or endorsed by Global, Bauer Media, Rayo or the BBC. Please respect each broadcaster's terms of use.
