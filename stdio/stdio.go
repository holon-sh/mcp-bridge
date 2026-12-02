package mcpstdio

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Run exposes a remote MCP server through a local transport and closes both
// connections when forwarding ends. A local EOF or closed local output completes
// normally. Remote disconnects, cancellation, and other transport failures return
// errors.
//
// Run sends the remote up to [proxy.MaxRequests] calls at once, so an HTTP
// remote's client should keep that many idle connections per host.
// [http.DefaultTransport], which a nil HTTPClient uses, keeps 2, and the
// connections of other concurrent calls close after them.
func Run(ctx context.Context, remote, local mcp.Transport) error {
	downstream, err := local.Connect(ctx)
	if err != nil {
		return err
	}
	defer downstream.Close()
	if httpRemote, ok := remote.(*mcp.StreamableClientTransport); ok {
		localConnection := downstream
		stop := context.AfterFunc(ctx, func() { localConnection.Close() })
		message, err := downstream.Read(ctx)
		stop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		downstream = &replayConnection{Connection: downstream, first: message}
		if req, ok := message.(*jsonrpc.Request); ok && req.Method == "initialize" && req.IsCall() {
			var initialize mcp.InitializeParams
			if err := json.Unmarshal(req.Params, &initialize); err == nil && initialize.ClientInfo != nil && initialize.Capabilities != nil && proxy.IsLegacyVersion(initialize.ProtocolVersion) {
				translate, err := requiresTranslation(ctx, httpRemote, &initialize)
				if err != nil {
					return err
				}
				if translate {
					return runLegacy(ctx, httpRemote, downstream, &initialize)
				}
			}
		}
	}
	upstream, err := connectRemote(ctx, remote)
	if err != nil {
		return err
	}
	return proxy.Relay(ctx, upstream, downstream)
}
