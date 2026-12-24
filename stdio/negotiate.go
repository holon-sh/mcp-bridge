package mcpstdio

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	internalremote "github.com/holon-sh/mcp-bridge/internal/remote"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func requiresTranslation(ctx context.Context, remote *mcp.StreamableClientTransport, initialize *mcp.InitializeParams) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var status atomic.Int32
	transport := internalremote.Streamable(*remote, proxy.MaxMessageBytes, func(base http.RoundTripper, req *http.Request) (*http.Response, error) {
		res, err := base.RoundTrip(req)
		if err == nil {
			status.Store(int32(res.StatusCode))
		}
		return res, err
	})
	client := mcp.NewClient(initialize.ClientInfo, &mcp.ClientOptions{Capabilities: initialize.Capabilities})
	var versions []string
	var discoveryError error
	var discoveryStatus int32
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "initialize" {
				return nil, cmp.Or[error](discoveryError, proxy.UnsupportedVersion(proxy.CurrentVersion, versions))
			}
			// Connect only sends discovery here: initialize is intercepted above,
			// and this probe has no notification handlers that open subscriptions.
			result, err := next(ctx, method, req)
			discoveryError, discoveryStatus = err, status.Load()
			var rpcErr *jsonrpc.Error
			if errors.As(err, &rpcErr) && rpcErr.Code == mcp.CodeUnsupportedProtocolVersion {
				var data mcp.UnsupportedProtocolVersionData
				_ = json.Unmarshal(rpcErr.Data, &data)
				versions = data.Supported
			}
			if err == nil {
				versions = result.(*mcp.DiscoverResult).SupportedVersions
			}
			return result, err
		}
	})
	session, err := client.Connect(ctx, transport, &mcp.ClientSessionOptions{ProtocolVersion: proxy.CurrentVersion})
	legacy := slices.ContainsFunc(versions, proxy.IsLegacyVersion)
	if err == nil {
		defer session.Close()
		return !legacy, nil
	}
	if legacy {
		return false, nil
	}
	var rpcErr *jsonrpc.Error
	hasRPCError := errors.As(err, &rpcErr)
	modernError := hasRPCError && (rpcErr.Code == mcp.CodeHeaderMismatch || rpcErr.Code == mcp.CodeMissingRequiredClientCapabilities || rpcErr.Code == mcp.CodeUnsupportedProtocolVersion)
	if modernError || discoveryStatus == http.StatusUnauthorized || discoveryStatus == http.StatusForbidden || discoveryStatus == http.StatusTooManyRequests || discoveryStatus >= 500 {
		return false, err
	}
	if discoveryStatus >= 400 || (hasRPCError && rpcErr.Code == jsonrpc.CodeMethodNotFound) {
		return false, nil
	}
	return false, err
}

type replayConnection struct {
	mcp.Connection
	first jsonrpc.Message
}

func (c *replayConnection) Read(ctx context.Context) (jsonrpc.Message, error) {
	if c.first != nil {
		message := c.first
		c.first = nil
		return message, nil
	}
	return c.Connection.Read(ctx)
}
