# wic-dock

The dock is a service that keeps what machines made: files, JSON records,
results that can be made again, and the logs of runs. It keeps them in a
folder or in an S3-compatible bucket. Anyone who reaches it may read what it
holds. Writing and deleting need a token.

`openapi.yaml` describes everything another program may ask of it, and is
all a caller needs.

## Start it with Docker

It needs Docker 25 or later, with Compose. Make a token, and keep it where
the program that will write to the dock reads its secrets:

```sh
openssl rand -hex 32 > token
printf %s "$(cat token)" | sha256sum
```

Copy `.env.example` to `.env`, and give `DOCK_CALLERS` a name for that program
followed by the 64 characters the second command printed:

```
DOCK_CALLERS=me 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
```

Then start the service, and ask it whether it is there:

```sh
docker compose up -d --wait
curl -i http://127.0.0.1:8001/v1/health
```

It answers `204`, with its version. It starts again by itself after a crash
or a restart of the machine, and keeps its files in the volume `data`.

## Start it without Docker

It needs Python 3.14 and [uv](https://docs.astral.sh/uv/), which installs that
Python when it is missing. Make the token as above, then:

```sh
mkdir -p "$HOME/dock"
export DOCK_STORE="file://$HOME/dock"
export DOCK_CALLERS="me $(printf %s "$(cat token)" | sha256sum | cut -d' ' -f1)"
uv run --locked --no-dev dock serve
```

## A first request

The dock stores a file under the key its caller gives it:

```sh
curl -T README.md -H "Authorization: Bearer $(cat token)" "http://127.0.0.1:8001/v1/file?key=notes/readme.md"
curl "http://127.0.0.1:8001/v1/files?prefix=notes/"
curl "http://127.0.0.1:8001/v1/file?key=notes/readme.md"
```

The `dock` command does the same from a terminal. `DOCK` gives the service's
address, and `DOCK_TOKEN` the token, which only `put` needs:

```sh
export DOCK=http://127.0.0.1:8001
DOCK_TOKEN="$(cat token)" uv run --locked --no-dev dock put notes/license.txt LICENSE
uv run --locked --no-dev dock find notes/
uv run --locked --no-dev dock fetch notes/license.txt --out copy.txt
```

## Settings

They come from the environment, else from the `.env` file of the working
folder.

| Setting | What it says |
| --- | --- |
| `DOCK_STORE` | where the service keeps its files: `file:///path`, a folder that exists, or `s3://bucket/prefix`. With Docker, a folder is given as `DOCK_DATA` instead |
| `DOCK_STORE_ACCESS_KEY_ID`, `DOCK_STORE_SECRET_ACCESS_KEY` | a bucket's keys, both needed |
| `DOCK_STORE_SESSION_TOKEN`, `DOCK_STORE_ENDPOINT_URL`, `DOCK_STORE_REGION` | a bucket's session token, its endpoint when it is not AWS, its region (`us-east-1` by default) |
| `DOCK_CALLERS` | who may write: a name then the SHA-256 of its token, the next one after a comma |
| `DOCK_TOKENS` | the same in a file with one caller on each line, in place of `DOCK_CALLERS` |
| `DOCK_MAX_RECORD_BYTES`, `DOCK_MAX_FILE_BYTES`, `DOCK_MAX_REQUESTS`, `DOCK_STALL_SECONDS` | the limits `openapi.yaml` marks with a * |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the address of an OpenTelemetry collector that takes OTLP over HTTP, for example `http://127.0.0.1:4318`. The service sends it traces, metrics and logs, and nothing when it is unset. This setting and the other `OTEL_*` variables of the Python SDK come from the environment alone |

The service reads its settings when it starts.

What the service sends to a collector names no file, run, caller or address. The
lines it writes on the terminal name callers and files, and end with the trace
they belong to.

With Docker, `.env.example` lists the few settings that belong to Compose: the
port, the folder and its user, the domain.

### A bucket

Its keys need to read, write, delete and list files, and to abort uploads in
parts. They can be limited to the prefix.

The bucket may hold files of other programs. The service changes or removes a
file only when a request names its key, and it lists and gives, as its own, any
file under the prefix whose name is a key. Give it a prefix of its own to keep
the two apart.

A service that is killed gives up its unfinished uploads when it next starts on
the same machine, where it wrote them down: in `~/.cache/dock`, or in the volume
with Docker. It cannot tell its own from those of other programs otherwise, and
leaves them. Set a rule on the bucket that aborts incomplete
uploads after a few days: their parts take room that no list of files shows.

One service runs on a store at a time, and a second one refuses to start. On a
bucket it knows that from the file `.dock-service`, which needs a store that
supports conditional writes. The service says when its store does not, and
nothing then stops a second one on another machine: never start it.

### Room on the disk

An upload is gathered on the service's own disk before it takes its place, for a
bucket too. That disk needs room for the largest files sent at the same time,
with 16 MiB more for each, and for twice the largest results.

## On a server, for other machines

The service speaks HTTP, where a token can be read on the way. Compose opens it
to its own machine alone, and other machines reach it through Caddy, which
speaks HTTPS and gets its certificate by itself. The server needs a name that
points at it and its ports 80 and 443 open. Give that name in `.env`:

```
DOMAIN=dock.example.org
```

```sh
docker compose --profile https up -d --wait
curl -i https://dock.example.org/v1/health
```

Without Docker, leave the service on `127.0.0.1` and put a server that speaks
HTTPS in front of it.

What the dock holds can then be read by anyone. Put nothing there that is not
public, or let only the machines that need it reach the server.

**Tokens.** Each program that writes has its own. To take one back, remove it
from `DOCK_CALLERS` and run `docker compose up -d` again.

**Another program on the same machine.** One that runs in a container of its
own compose file cannot use `127.0.0.1`, which is its own container. It joins
the dock's network and asks `http://dock:8001`:

```yaml
services:
  program:
    networks: [default, wic-dock]
networks:
  wic-dock:
    external: true
```

In the same way, when the bucket is served by a container of another compose
file, a `compose.override.yaml` beside `compose.yaml` makes the service `dock`
join that network, and `DOCK_STORE_ENDPOINT_URL` names that container.

**Backup.** The volume holds everything the dock keeps, and `.env` says who may
write, so keep a copy of both. Stop the service while it is copied:

```sh
docker compose stop
docker compose run --rm -T --no-deps --entrypoint tar dock -C /data -cf - . > dock-backup.tar
docker compose start
```

To put it back in a new, empty volume, before its service first starts:

```sh
docker compose run --rm -T --no-deps --entrypoint tar dock -C /data -xf - < dock-backup.tar
docker compose up -d --wait
```

For a bucket, use what its provider offers.

**Update.** Make a backup, then:

```sh
git pull
docker compose up -d --build --wait
```

A dock filled by an earlier version is opened as it is, and opening it changes
none of its files. A name that ends in `.zst` there is either a file that
version compressed, or one it was given under that very name. The service looks
at the end of such a file the first time it finds or lists it, one request each
on a bucket, so the first list of many is slower. When it cannot be sure that
the dock compressed the file, it gives it as it is, under the name it has, and
the log says so when the shorter name is asked for.

Version 0.1.0 can open the dock again. It gives what it had stored, the files
stored since that were not compressed, and all the lines of runs. It answers
`not_found` for the files compressed since, whose names end in `!.zst`, and, in
a folder, for those stored since when one key goes on after another, such as `a`
and `a/b`. Write nothing with it: a key could then have two files, and this
version would give the older one.

`Service-Version`, in the answer of `/v1/health`, says which version runs.

## How the code is cut

- `dock.controllers` holds the command and, in `http`, the routes and what
  keeps one connection from costing the service more than its share. They
  read and check what a request asks. Nothing below them knows HTTP.
- `dock.services` finds, reads and puts files in place, and does it for the
  logs of runs.
- `dock.ports` says the few file operations a place to keep files supplies.
  `dock.adapters` holds these places: a folder and a bucket.
- `dock.domain` holds what the rest shares and that touches nothing outside:
  names, records, the format of compressed files, errors.
- `dock.runtime` puts them together from the settings.

## Tests

```sh
uv run pytest -n 4 -m "not long and not docker"
uv run pytest -n 4 -m long
uv run pytest -m docker
```

The first line is the usual run. The last one needs Docker.
