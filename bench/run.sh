#!/bin/sh
# Measures mcp-bridge and other MCP bridges between stdio and Streamable HTTP, in both directions, and redraws the
# chart in the README.
# It needs go, node, npm and uv, and installs the other bridges under $BENCH_WORK.
#
#   bench/run.sh [runs]
set -eu
cd "$(dirname "$0")/.."
work=${BENCH_WORK:-${TMPDIR:-/tmp}/mcp-bridge-bench}
mkdir -p "$work"

[ -d "$work/node_modules" ] || npm install --silent --prefix "$work" supergateway@4.4.0 mcp-proxy@6.11.3 mcp-remote@0.17.2
[ -d "$work/mcp-proxy-py" ] || {
	uv venv -q -p 3.12 "$work/mcp-proxy-py"
	uv pip install -q -p "$work/mcp-proxy-py" mcp-proxy==0.15.2
}
[ -x "$work/bin/mcp-proxy" ] || GOBIN="$work/bin" go install github.com/tbxark/mcp-proxy@v1.6.0
go build -o "$work/mcp-bridge" ./cmd/mcp-bridge
go build -o "$work/echo" ./bench/echo
go build -o "$work/bench" ./bench
cat >"$work/tbxark.json" <<CONFIG
{
  "mcpProxy": {"addr": "127.0.0.1:4204", "baseURL": "http://127.0.0.1:4204", "name": "bench", "version": "1", "type": "streamable-http", "options": {"logEnabled": false}},
  "mcpServers": {"echo": {"command": "$work/echo"}}
}
CONFIG

# measure <name> <url> [command] [flag]
measure() {
	# A bridge that does not reuse its connections leaves thousands in TIME_WAIT, which would starve the next one.
	while [ "$(netstat -an 2>/dev/null | grep -c TIME_WAIT)" -gt 1000 ]; do sleep 1; done
	"$work/bench" -name "$1" -url "$2" -cmd "${3:-}" ${4:-} -echo "$work/echo" -log "$work/bridge.log" ||
		printf '%s\t\t\tfailed\n' "$1"
}
bin=$work/node_modules/.bin
for _ in $(seq "${1:-3}"); do
	# A stdio server, called over Streamable HTTP.
	measure "serve	none (stdio)" stdio
	measure "serve	holon-sh/mcp-bridge" http://127.0.0.1:4200/mcp \
		"$work/mcp-bridge serve --listen 127.0.0.1:4200 -- \$BENCH_SERVER"
	measure "serve	supercorp-ai/supergateway" http://127.0.0.1:4201/mcp \
		"$bin/supergateway --stdio \$BENCH_SERVER --outputTransport streamableHttp --stateful --host 127.0.0.1 --port 4201 --logLevel none"
	measure "serve	sparfenyuk/mcp-proxy" http://127.0.0.1:4202/mcp \
		"$work/mcp-proxy-py/bin/mcp-proxy --host 127.0.0.1 --port 4202 --log-level WARNING \$BENCH_SERVER"
	measure "serve	punkpeye/mcp-proxy" http://127.0.0.1:4203/mcp \
		"$bin/mcp-proxy --host 127.0.0.1 --port 4203 --server stream -- \$BENCH_SERVER"
	measure "serve	tbxark/mcp-proxy" http://127.0.0.1:4204/echo/mcp \
		"$work/bin/mcp-proxy -config $work/tbxark.json -log-level error"
	# The same, called as an MCP 2026-07-28 client, by the bridges that serve that version.
	measure "serve-2026	holon-sh/mcp-bridge" http://127.0.0.1:4200/mcp \
		"$work/mcp-bridge serve --listen 127.0.0.1:4200 -- \$BENCH_SERVER" -current
	measure "serve-2026	punkpeye/mcp-proxy" http://127.0.0.1:4203/mcp \
		"$bin/mcp-proxy --host 127.0.0.1 --port 4203 --server stream -- \$BENCH_SERVER" -current
	# A Streamable HTTP server, called over stdio.
	measure "connect	none (HTTP)" '$BENCH_REMOTE'
	measure "connect	holon-sh/mcp-bridge" stdio "$work/mcp-bridge connect \$BENCH_REMOTE"
	measure "connect	supercorp-ai/supergateway" stdio "$bin/supergateway --streamableHttp \$BENCH_REMOTE --logLevel none"
	measure "connect	sparfenyuk/mcp-proxy" stdio \
		"$work/mcp-proxy-py/bin/mcp-proxy --transport streamablehttp --log-level WARNING \$BENCH_REMOTE"
	measure "connect	punkpeye/mcp-remote" stdio "$bin/mcp-remote \$BENCH_REMOTE --transport http-only"
	# The same, called as an MCP 2026-07-28 client, by the bridges that answer one, of a server that also serves it.
	measure "connect-2026	none (HTTP)" '$BENCH_REMOTE' "" -current
	measure "connect-2026	holon-sh/mcp-bridge" stdio "$work/mcp-bridge connect \$BENCH_REMOTE" -current
	measure "connect-2026	punkpeye/mcp-remote" stdio "$bin/mcp-remote \$BENCH_REMOTE --transport http-only" -current
	# Called as an MCP 2025-06-18 client, of a server that serves MCP 2026-07-28 alone, which only mcp-bridge translates for.
	measure "connect-translated	holon-sh/mcp-bridge" stdio "$work/mcp-bridge connect \$BENCH_REMOTE" -current-remote
done | tee "$work/results.tsv"
go run ./bench/chart <"$work/results.tsv"
