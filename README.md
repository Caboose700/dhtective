# dhtective

*Pronounced "detective". The "h" is silent.*

A small, self-hosted search engine for the BitTorrent DHT. It finds torrents by
asking DHT nodes what they know about, fetches each torrent's name and file list
from peers, and puts the result in a local database with a simple search page.

- **Metadata only.** It never downloads or shares the contents of torrents.
- **Outbound only.** It needs no forwarded port and doesn't answer DHT queries.
- **Made to run behind a VPN**, inside a [gluetun](https://github.com/qdm12/gluetun)
  container's network.
- **Self-contained.** One static Go binary and a SQLite database, in a read-only
  container without root or any capabilities.

> **This project is "vibe coded".** I had it built purely for my own use, and
> nearly all of it, including this README, was written by Claude, Anthropic's AI
> model. It has been working well for me, and I'm sharing it in case it's useful
> to someone else, but keep that in mind when deciding whether to run it.

## Before you run it

- **The search page has no login.** Anyone who can reach the port can use it, so
  don't expose it to the internet. `ALLOWED_HOSTS` stops other websites from
  reaching it through your browser; it is not access control.
- **It indexes whatever it finds**, which can include offensive or illegal
  material. The [blocklist](#blocklist) keeps out names you choose, but nothing
  is filtered by default.
- **DHT nodes and peers see the IP address you connect from.** That's the VPN's
  address when it runs inside gluetun's network.

## Getting started

You need Linux, [Podman](https://podman.io/), and a working gluetun container run
by the same Podman user. Go itself isn't needed; everything is built in containers.

1. Publish the search page's port **on the gluetun container**, as dhtective
   shares its network. For example, add this to its `podman run` options:

   ```
   --publish 127.0.0.1:8075:8075/tcp
   ```

2. If your gluetun container isn't named `gluetun`, say what it's called:

   ```bash
   export GLUETUN_CONTAINER=my-gluetun
   ```

3. Build and start dhtective from a clone of this repository:

   ```bash
   ./dev.sh build
   ./dev.sh run
   ./dev.sh logs
   ```

4. Open <http://localhost:8075>. The index starts out empty and fills up as
   torrents are found.

If you recreate or restart gluetun, run `./dev.sh stop` and `./dev.sh run` so that
dhtective joins its new network. The index is kept in the `dhtective-data` volume.

## Searching

All words must match, in the torrent's name or its file names. You can also use
`"exact phrase"`, `-exclude` and `prefix*`. Seeder counts are estimates.

## Settings

Settings are environment variables. `./dev.sh run` passes on those that are set
in your shell, for example `DHT_QPS=50 ./dev.sh run`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `REQUIRE_INTERFACE` | `tun0` | Network interface that must be up. dhtective won't start without it, and pauses if it goes down. |
| `DHT_PORT` | `0` | Local UDP port; `0` picks a free one. |
| `DHT_QPS` | `100` | Maximum DHT queries per second. |
| `METADATA_CONCURRENCY` | `64` | How many torrents' metadata to fetch at once. |
| `SCRAPE_CONCURRENCY` | `128` | How many torrents' seeders to count at once. Shares `DHT_QPS` with the rest of the crawler. |
| `MAX_FILES_PER_TORRENT` | `100` | Files stored per torrent; the largest are kept. After raising it, torrents already in the index get their missing files when they are seen again and a peer still has their metadata. Lowering it only affects new torrents. |
| `WEB_PORT` | `8075` | Port of the search page. |
| `ALLOWED_HOSTS` | `localhost,127.0.0.1` | Comma-separated host names or IPv4 addresses, without ports, that the page may be opened under. |
| `LOG_INTERVAL` | `30s` | How often statistics are logged. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. |

To use the page from another device on your network, publish the port on an address
that device can reach, and add the name or address you type in the browser to
`ALLOWED_HOSTS`.

### Blocklist

Torrents whose name, or any file name, matches the blocklist are never stored or
logged. Copy [`blocklist.example.txt`](blocklist.example.txt), which explains the
format, to `blocklist.txt` and add your entries. Then run `./dev.sh stop` and
`./dev.sh run`. Torrents that are already in the index are not removed.

## Without gluetun

`dev.sh run` only supports gluetun, but dhtective itself only needs an interface
to check. For another VPN, start the image yourself with `podman run`, attach it
to the VPN's network, set `REQUIRE_INTERFACE` to the VPN's interface, and mount a
volume at `/data`.

The interface check is not a kill switch: dhtective doesn't force its traffic
through that interface. Your VPN setup has to do that, as gluetun's firewall does.
If you name an ordinary interface instead, the DHT and peers see your real IP
address.

## Development

| Command | What it does |
| --- | --- |
| `./dev.sh build` | Builds the container image. |
| `./dev.sh test` | Runs `go vet`, race tests, short fuzz runs and `govulncheck`. |
| `./dev.sh tidy` | Runs `go mod tidy` and `gofmt`. |
| `./dev.sh run` | Starts the crawler and search page. |
| `./dev.sh logs` | Shows the logs. |
| `./dev.sh stop` | Stops and removes the container, but keeps the index. |

It uses these BitTorrent specifications:
[BEP 5](https://www.bittorrent.org/beps/bep_0005.html) (DHT),
[9](https://www.bittorrent.org/beps/bep_0009.html) and
[10](https://www.bittorrent.org/beps/bep_0010.html) (metadata from peers),
[33](https://www.bittorrent.org/beps/bep_0033.html) (seeder estimates),
[43](https://www.bittorrent.org/beps/bep_0043.html) (read-only nodes),
[51](https://www.bittorrent.org/beps/bep_0051.html) (infohash sampling) and
[52](https://www.bittorrent.org/beps/bep_0052.html) (v2 torrents).

## License

Public domain, under the [Unlicense](LICENSE). Dependencies have their own licenses.
