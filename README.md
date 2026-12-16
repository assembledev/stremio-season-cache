# Season Cache for Stremio

Choose an episode in Stremio, pick **1080p** or **4K**, and start watching.
The add-on downloads the rest of that season in the background. Close Stremio
and it keeps going. Next time you open an episode, **Ready on disk** means the
whole file is available locally.

Season Cache runs as one Linux process with an embedded BitTorrent client.
It works with the usual Stremio series pages, autoplay and subtitle add-ons.
It currently uses Cinemeta for episode lists and Torrentio for release
mappings. No separate download manager or database is required.

## Try it locally

Choose an empty private directory with enough free space. This example gives
the cache a 40 GiB budget. Use a recent stable Rust toolchain, a C compiler
and make, or use the included Nix flake.

```sh
export CACHE_GIB=40
cargo run --release --locked -- "$HOME/.cache/stremio-season-cache"
```

With Nix, run this from a clean checkout instead.

```sh
CACHE_GIB=40 nix run path:. -- "$HOME/.cache/stremio-season-cache"
```

In another terminal, read the installation URL.

```sh
cat "$HOME/.cache/stremio-season-cache/manifest-url"
```

Paste it into **Add-ons → Add add-on** in Stremio on the same machine.
Keep the URL private. Anyone who can reach the endpoint and knows the URL
can play media and start downloads.

Open a series and select an episode. **Season Cache** offers one complete
release for each available resolution. The size beside the action estimates
the entire season. Autoplay follows the chosen release. You can choose a
different resolution from the source list at any time.

## Run on a server

Run one instance per cache directory, as an unprivileged user. The directory
is created with mode `0700` if missing. Keep it across restarts. The service
checks local pieces and resumes partial downloads on startup.

| Setting | Meaning |
| --- | --- |
| `CACHE_GIB` | Required positive integer. Space reserved for selected torrent pieces, in GiB. |
| `PORT` | Defaults to `17741`. HTTP listens on IPv4 loopback. BitTorrent DHT uses the same UDP port. |
| `ORIGIN` | URL used in the manifest and playback links. Defaults to the loopback HTTP address. |

For a remote player, put a private HTTPS reverse proxy in front of the
loopback listener. Set `ORIGIN` to its origin, such as `https://media.example.org`.
Forward the path and range headers unchanged. Restrict access to your devices
and keep request URLs out of logs. Install the generated URL on the player.
To rotate it, stop the process, remove `access` from the cache directory,
restart and reinstall the add-on.

`GET /health` returns HTTP 204 without the installation key once the server
is listening for requests. It does not contact providers or start downloads.

## Cache behavior

- Browsing and HTTP HEAD requests do not start downloads. The first valid
  media GET selects the season as soon as the requested bytes arrive. Even
  a one-byte player probe can start a download.
- If a new release times out or is unavailable when starting from byte zero,
  the add-on tries one other release at the same resolution if available.
  Seeks stay on the file that opened. If playback stalls later, reopen the
  source list. For five minutes the add-on prefers alternatives to failed
  releases. A fully cached episode still wins.
- The budget covers the selected torrent pieces, counting shared boundaries
  once. A new selection must start playing and save successfully before it
  can evict another release. Eviction takes the least recently played idle
  releases first. Seasons in the same torrent count and leave together.
- Active streams and releases played within the last five minutes are
  protected. HTTP 507 means there is no room for the selection, including
  any other seasons already selected in that torrent.
- On restart the cache keeps the newest selections that fit the current
  budget. It skips damaged entries and reports their directory names on
  stderr. Stop the service before repairing or removing one of these.
- Leave headroom for incoming pieces, skipped entries and filesystem metadata.
  Use a dedicated filesystem or filesystem quota for a hard disk ceiling.
- Media stays in its original format. The player handles codecs and subtitles.
  Subtitles and catalog data may still require an internet connection.

Each release gets up to 30 seconds for torrent metadata and 20 seconds for
the first bytes. A new torrent that has received payload gets another 20
seconds to finish the first piece. A later 20-second stall closes the
response. The cache keeps the most recent stalled read prioritized until
its piece arrives, a newer read stalls, or the release is evicted.
HTTP 504 indicates a timeout and HTTP 502 an unavailable provider
or release. Local episodes remain playable during a provider outage.

## Coverage and privacy

The add-on supports IMDb series with 2–64 consecutively numbered episodes in
a season. Every episode must have a distinct file index in the same release.
Movies, partial seasons and resolutions below 1080p are skipped. A complete
listing does not guarantee that peers are online.

Cinemeta and Torrentio receive catalog requests. BitTorrent peers see the
server's connection address. The client uses IPv4 DHT with trackers, local
peer discovery and payload uploads disabled.

## Development

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The tests use synthetic files and a private loopback peer. They exercise
streaming, concurrent requests, partial downloads, restart, eviction and
failure recovery without a public swarm or Stremio account.

## License

[MIT](LICENSE)
