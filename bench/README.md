# Benchmark

`bench/run.sh` measures how long an MCP tool call takes through mcp-bridge and through the other bridges between
stdio and Streamable HTTP with more than 100 stars on GitHub, and redraws the chart in the [README](../README.md). It
needs `go`, `node`, `npm` and `uv`.

```sh
bench/run.sh      # three runs of each bridge
```

Behind every bridge is [`bench/echo`](echo/main.go), an MCP server on the official Go SDK with one tool that answers
with the text it is given. `bench` calls that tool through the bridge, as an MCP 2025-06-18 client:

- 1,000 times from one caller, for the median time of a call;
- from 32 callers on one session for five seconds, for the calls a second.

A call the bridge refuses, or answers with anything but the text it was given, counts as a failure.

It measures both directions:

- **serve**: the bridge starts `bench/echo` over stdio, and `bench` calls it over Streamable HTTP.
- **connect**: `bench/echo` serves Streamable HTTP, and `bench` calls the bridge over stdio.

The row without a bridge is `bench` calling `bench/echo` directly, over stdio for serve and over Streamable HTTP for
connect: the floor a bridge adds to. The chart is of the median time of a call from an MCP 2025-06-18 client, with serve
as "stdio to HTTP" and connect as "HTTP to stdio", and leaves that row out.

## Results

2 December 2026, Apple M5 Pro, the median and range of three runs, fastest call first. No call failed in these runs.

### serve: a stdio server, called over Streamable HTTP

| Bridge | A call | Calls a second |
| --- | --- | --- |
| none, over stdio | 43.0 µs (42.0 to 48.0) | 21,003 (20,124 to 22,549) |
| holon-sh/mcp-bridge, at 8bf3fa2 | 123 µs (123 to 124) | 14,709 (13,799 to 14,881) |
| tbxark/mcp-proxy (v1.6.0) | 127 µs (126 to 213) | 11,016 (10,516 to 11,473) |
| supercorp-ai/supergateway (`supergateway` 4.4.0) | 153 µs (148 to 165) | 14,614 (14,295 to 14,905) |
| punkpeye/mcp-proxy (`mcp-proxy` 6.11.3) | 210 µs (196 to 220) | 12,830 (11,480 to 12,972) |
| sparfenyuk/mcp-proxy (`mcp-proxy` 0.15.2) | 668 µs (663 to 688) | 2,946 (2,846 to 3,271) |

Called as an MCP 2026-07-28 client, by the two bridges that serve that version:

| Bridge | A call | Calls a second |
| --- | --- | --- |
| holon-sh/mcp-bridge, at 8bf3fa2 | 196 µs (189 to 197) | 5,935 (5,802 to 5,983) |
| punkpeye/mcp-proxy (`mcp-proxy` 6.11.3) | 260 µs (250 to 320) | 12,596 (11,809 to 13,386) |

### connect: a Streamable HTTP server, called over stdio

| Bridge | A call | Calls a second |
| --- | --- | --- |
| none, over Streamable HTTP | 72.0 µs (70.0 to 75.0) | 11,181 (10,324 to 11,451) |
| holon-sh/mcp-bridge, at 8bf3fa2 | 127 µs (119 to 127) | 6,013 (5,862 to 8,320) |
| supercorp-ai/supergateway (`supergateway` 4.4.0) | 239 µs (229 to 256) | 8,171 (7,951 to 9,075) |
| punkpeye/mcp-remote (`mcp-remote` 0.17.2) | 319 µs (300 to 331) | 7,405 (7,291 to 7,496) |
| sparfenyuk/mcp-proxy (`mcp-proxy` 0.15.2) | 1.54 ms (1.52 to 1.55) | 801 (757 to 883) |

The machine was not idle: other work kept its load average near 5.5, which widens the ranges. The sparfenyuk/mcp-proxy
serve row is from three runs after the others, because a process left from an earlier trial held its port during them.

## What differs between the bridges

- **Protocol upstream.** In connect, mcp-bridge finds that `bench/echo` serves MCP 2026-07-28 and calls it that way,
  one HTTP request a call. The others hold a 2025 session with it.
- **Connections.** In connect, the other bridges reuse their HTTP connections to `bench/echo`. mcp-bridge uses
  `http.DefaultTransport`, which keeps two idle connections a host, so it opens a new one for most concurrent calls
  and leaves it in TIME_WAIT. In three later runs this used up the ephemeral ports and 18 to 102 of about 40,000
  calls failed. `run.sh` waits for those sockets to close before the next bridge.
- **Checks.** Called as an MCP 2026-07-28 client, mcp-bridge lists the server's tools before every `tools/call`, to
  check the call's `x-mcp-header` arguments against the tool's schema: two round trips to the server a call.

## How each bridge is run

| Bridge | Stars | Version | serve | connect |
| --- | --- | --- | --- | --- |
| [supercorp-ai/supergateway](https://github.com/supercorp-ai/supergateway) | 3.0k | 4.4.0 | `--outputTransport streamableHttp --stateful` | `--streamableHttp URL` |
| [sparfenyuk/mcp-proxy](https://github.com/sparfenyuk/mcp-proxy) | 2.9k | 0.15.2 | `mcp-proxy --port PORT SERVER` | `--transport streamablehttp URL` |
| [punkpeye/mcp-remote](https://github.com/punkpeye/mcp-remote) | 1.7k | 0.17.2 | | `mcp-remote URL --transport http-only` |
| [tbxark/mcp-proxy](https://github.com/tbxark/mcp-proxy) | 750 | 1.6.0 | a `streamable-http` config with one stdio server | |
| [punkpeye/mcp-proxy](https://github.com/punkpeye/mcp-proxy) | 300 | 6.11.3 | `--server stream` | |

supergateway is run `--stateful`: without it, it starts a new server process for every HTTP request.

Gateways that do more than bridge a transport, such as
[agentgateway/agentgateway](https://github.com/agentgateway/agentgateway),
[IBM/mcp-context-forge](https://github.com/IBM/mcp-context-forge) and
[docker/mcp-gateway](https://github.com/docker/mcp-gateway), are left out, as is
[open-webui/mcpo](https://github.com/open-webui/mcpo), which serves OpenAPI rather than MCP.
