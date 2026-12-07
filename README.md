# ping-pong-MACHINE

A small heartbeat registry that lets child agents keep checking one another while the primary is unavailable. Use the Go package in Go services or run the same agent as a static executable next to workers written in other languages.

## Build

```sh
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ping-pong-machine ./cmd/ping-pong-machine
```

Use Go 1.25 or newer. The executable has no runtime language dependency. In a multi-stage container build, copy it from the Go build stage to `/usr/local/bin/ping-pong-machine` in the worker image. Build for the image's architecture.

## Configure

Every agent reads `PING_PONG_TOKEN` from its environment. Run the HTTP endpoints on a private network, since the shared token travels with every request. Give each process its own listen endpoint and, if configured, its own writable state file.

A primary configuration defines the published roster.

```json
{
  "name": "main",
  "bind": {"ip": "127.0.0.1", "port": 8100},
  "state_path": "state/main.json",
  "members": {
    "lead-watcher": {"ip": "127.0.0.1", "port": 8101},
    "lead-screener": {"ip": "127.0.0.1", "port": 8102}
  }
}
```

A child configuration identifies the primary and the child's own endpoint. Use the corresponding name, port and state file for the second child.

```json
{
  "name": "lead-watcher",
  "bind": {"ip": "127.0.0.1", "port": 8101},
  "state_path": "state/lead-watcher.json",
  "main": {"ip": "127.0.0.1", "port": 8100}
}
```

Run one process per configuration with `ping-pong-machine -config node.json`. In containers, set `bind.ip` to the private interface or `0.0.0.0`. A child can then set its advertised `address` to a reachable endpoint such as `{"host":"lead-watcher","port":8101}`. Use that same address under the primary's `members` and optional child seed lists. The port defaults to 8100.

The primary records `update_at` in UTC when it accepts a heartbeat from a configured name. The authenticated `GET /nodes` endpoint returns the roster, and `GET /status` reports the local mode and next peer. `update_at` is null until the first primary heartbeat.

| Situation | Child behavior |
| --- | --- |
| Primary responds | Send a heartbeat every 2 seconds and save the returned roster when a state path is configured. |
| Primary is unavailable | Walk the roster by name, skipping peers that fail to answer. Retry the primary approximately every 10 seconds. |
| No peer responds | Keep the local endpoint available and continue checking for recovery. |
| Child starts without a cached roster | Use a configured seed, or wait for the first primary response. A seed uses the same `members` format and includes the child itself. |

## Embed

In a Go service, call `pingpong.New(config, token)` and run `agent.Run(ctx)` in a goroutine. Cancel the context on shutdown, and read `agent.Status()` or `agent.Nodes()` when the host needs the latest view.

For Trading Lab's long-running Ruby commands such as `watch-leaders`, `screen-leaders` and `collect-okx`, run one agent per participating worker. The worker can launch the executable with `Process.spawn` and send it TERM and reap it in the worker's existing shutdown path. A container supervisor can also own that lifecycle. Keep the heartbeat independent of the collection and screening loops, and give each agent a unique name and a private endpoint. The worker owns retries and persistence for its workload.

```sh
go test -race ./...
```
