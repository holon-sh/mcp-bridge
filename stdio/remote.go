package mcpstdio

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/holon-sh/mcp-bridge/internal/remote"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type remoteDelivery struct {
	message jsonrpc.Message
	err     error
}

type remoteConnection struct {
	mcp.Connection
	ctx        context.Context
	cancel     context.CancelFunc
	closeCtx   context.CancelFunc
	client     *http.Client
	endpoint   string
	incoming   chan remoteDelivery
	mu         sync.Mutex
	version    string
	initialize jsonrpc.ID
	calls      map[jsonrpc.ID]context.CancelFunc
	once       sync.Once
	writes     sync.WaitGroup
	closed     bool
	queries    map[jsonrpc.ID]chan *jsonrpc.Response
	// tools keeps the remote's tool listing for the argument headers of
	// 2026-07-28 calls, and watching records that watchTools has started.
	tools    proxy.ToolHeaders
	watching bool
}

type remoteHeadersKey struct{}

func connectRemote(ctx context.Context, transport mcp.Transport) (mcp.Connection, error) {
	ctx, cancel := context.WithCancel(ctx)
	r := &remoteConnection{ctx: ctx, cancel: cancel, incoming: make(chan remoteDelivery, 8), calls: make(map[jsonrpc.ID]context.CancelFunc), queries: make(map[jsonrpc.ID]chan *jsonrpc.Response)}
	connCtx, closeCtx := context.WithCancel(context.WithoutCancel(ctx))
	r.closeCtx = closeCtx
	stopConnect := context.AfterFunc(ctx, closeCtx)
	defer stopConnect()
	switch t := transport.(type) {
	case *mcp.StreamableClientTransport:
		r.endpoint = t.Endpoint
		copyTransport := remote.Streamable(*t, proxy.MaxMessageBytes, func(base http.RoundTripper, req *http.Request) (*http.Response, error) {
			r.mu.Lock()
			version := r.version
			r.mu.Unlock()
			if version != "" {
				req.Header.Set(proxy.HeaderProtocolVersion, version)
			}
			headers, _ := req.Context().Value(remoteHeadersKey{}).(http.Header)
			maps.Copy(req.Header, headers)
			return base.RoundTrip(req)
		})
		r.client = copyTransport.HTTPClient
		transport = copyTransport
	case *mcp.SSEClientTransport:
		copyTransport := *t
		copyTransport.MaxEventSize = remote.EventSize(copyTransport.MaxEventSize, proxy.MaxMessageBytes)
		transport = &copyTransport
	}
	conn, err := transport.Connect(connCtx)
	if err != nil {
		cancel()
		closeCtx()
		return nil, err
	}
	r.Connection = conn
	go r.read()
	return r, nil
}

func (r *remoteConnection) deliver(msg jsonrpc.Message, err error) {
	select {
	case r.incoming <- remoteDelivery{msg, err}:
	case <-r.ctx.Done():
	}
}

func (r *remoteConnection) read() {
	for {
		msg, err := r.Connection.Read(r.ctx)
		if response, ok := msg.(*jsonrpc.Response); ok {
			r.mu.Lock()
			query := r.queries[response.ID]
			if query != nil {
				r.mu.Unlock()
				query <- response
				continue
			}
			delete(r.calls, response.ID)
			initialize := response.ID == r.initialize
			if initialize {
				r.initialize = jsonrpc.ID{}
			}
			r.mu.Unlock()
			if initialize && response.Error == nil {
				var result mcp.InitializeResult
				if e := json.Unmarshal(response.Result, &result); e != nil {
					err = e
				} else if !proxy.IsLegacyVersion(result.ProtocolVersion) {
					err = errors.New("upstream initialize did not negotiate a supported legacy protocol")
				} else {
					r.mu.Lock()
					r.version = result.ProtocolVersion
					r.mu.Unlock()
					if r.client != nil {
						go r.listen()
					}
				}
			}
		}
		// The stdio client's own listens may carry tool list changes too.
		if notification, ok := msg.(*jsonrpc.Request); ok && notification.Method == "notifications/tools/list_changed" {
			r.tools.Changed()
		}
		r.deliver(msg, err)
		if err != nil {
			return
		}
	}
}

func (r *remoteConnection) listen() {
	req, _ := http.NewRequestWithContext(r.ctx, http.MethodGet, r.endpoint, nil)
	req.Header.Set("Accept", "text/event-stream")
	if id := r.Connection.SessionID(); id != "" {
		req.Header.Set("Mcp-Session-Id", id)
	}
	res, err := r.client.Do(req)
	if err != nil {
		r.deliver(nil, err)
		return
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusMethodNotAllowed {
		return
	}
	if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		r.deliver(nil, fmt.Errorf("MCP notification stream: HTTP %d", res.StatusCode))
		return
	}
	for msg, err := range remote.Events(res.Body, proxy.MaxMessageBytes) {
		if err != nil || r.ctx.Err() != nil {
			r.deliver(nil, cmp.Or(err, r.ctx.Err()))
			return
		}
		r.deliver(msg, nil)
	}
	r.deliver(nil, io.EOF)
}

func (r *remoteConnection) Read(ctx context.Context) (jsonrpc.Message, error) {
	select {
	case d := <-r.incoming:
		return d.message, d.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, r.ctx.Err()
	}
}

func (r *remoteConnection) Write(ctx context.Context, msg jsonrpc.Message) error {
	req, ok := msg.(*jsonrpc.Request)
	if !ok {
		return r.Connection.Write(ctx, msg)
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return mcp.ErrConnectionClosed
	}
	if req.Method == "initialize" {
		var params mcp.InitializeParams
		if err := json.Unmarshal(req.Params, &params); err != nil || !proxy.IsLegacyVersion(params.ProtocolVersion) {
			r.mu.Unlock()
			return errors.New("initialize requires a supported legacy protocol version")
		}
		r.version, r.initialize = params.ProtocolVersion, req.ID
	}
	if req.Method == "notifications/cancelled" {
		var params mcp.CancelledParams
		_ = json.Unmarshal(req.Params, &params)
		id, _ := jsonrpc.MakeID(params.RequestID)
		cancel := r.calls[id]
		delete(r.calls, id)
		notify := r.notifiesCancellation()
		r.mu.Unlock()
		var err error
		if notify {
			err = r.Connection.Write(ctx, msg)
		}
		if cancel != nil {
			cancel()
		}
		return err
	}
	if !req.IsCall() {
		r.mu.Unlock()
		return r.Connection.Write(ctx, msg)
	}
	if len(r.calls) >= proxy.MaxRequests {
		r.mu.Unlock()
		return errors.New("MCP request limit exceeded")
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r.calls[req.ID] = cancel
	r.writes.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.writes.Done()
		var params struct {
			Meta map[string]json.RawMessage `json:"_meta"`
		}
		_ = json.Unmarshal(req.Params, &params)
		var version string
		_ = json.Unmarshal(params.Meta[mcp.MetaKeyProtocolVersion], &version)
		var err error
		if r.client != nil && version >= proxy.CurrentVersion {
			if req.Method == proxy.MethodCallTool {
				r.watch(params.Meta, version)
			}
			err = r.writeCurrent(ctx, req)
		} else {
			err = r.Connection.Write(ctx, msg)
		}
		if err != nil && ctx.Err() == nil {
			var rpcErr *jsonrpc.Error
			if errors.As(err, &rpcErr) {
				r.mu.Lock()
				delete(r.calls, req.ID)
				r.mu.Unlock()
				r.deliver(&jsonrpc.Response{ID: req.ID, Error: rpcErr}, nil)
				cancel()
			} else {
				r.deliver(nil, err)
			}
		}
	}()
	return nil
}

// writeCurrent sends a 2026-07-28 request with its request metadata headers. A
// header mismatch against headers set from the kept tool listing may mean the
// listing is stale, so it lists the tools again and sends the request once
// more: the remote checks the headers before it handles the request.
func (r *remoteConnection) writeCurrent(ctx context.Context, req *jsonrpc.Request) error {
	for retry := true; ; retry = false {
		headers := make(http.Header)
		kept, err := r.tools.SetHeaders(ctx, headers, req, r.request)
		if err == nil {
			err = r.Connection.Write(context.WithValue(ctx, remoteHeadersKey{}, headers), req)
		}
		var rpcErr *jsonrpc.Error
		if !retry || !kept || !errors.As(err, &rpcErr) || rpcErr.Code != mcp.CodeHeaderMismatch {
			return err
		}
		r.tools.Changed()
	}
}

// watch starts watchTools once, with the _meta of a 2026-07-28 tools/call.
func (r *remoteConnection) watch(meta map[string]json.RawMessage, version string) {
	r.mu.Lock()
	start := !r.watching && !r.closed
	if start {
		r.watching = true
		r.writes.Add(1)
	}
	r.mu.Unlock()
	if start {
		go r.watchTools(meta, version)
	}
}

// watchTools holds a subscriptions/listen stream for the remote's tool list
// changes, so that r.tools can keep a listing until the list changes. Over
// HTTP each listen is a request of its own, which the stdio client's listens
// neither replace nor end. It listens again a second after an acknowledged
// listen ends, and stops if the remote does not acknowledge one.
func (r *remoteConnection) watchTools(meta map[string]json.RawMessage, version string) {
	defer r.writes.Done()
	delete(meta, "progressToken")
	params, _ := json.Marshal(map[string]any{"_meta": meta, "notifications": &mcp.NotificationSubscriptions{ToolsListChanged: true}})
	for r.listenTools(params, version) {
		select {
		case <-time.After(time.Second):
		case <-r.ctx.Done():
			return
		}
	}
}

// listenTools holds one subscriptions/listen stream with params until it ends,
// and reports whether the remote acknowledged tool list changes on it.
func (r *remoteConnection) listenTools(params json.RawMessage, version string) bool {
	id, _ := jsonrpc.MakeID(rand.Text())
	body, _ := jsonrpc.EncodeMessage(&jsonrpc.Request{ID: id, Method: "subscriptions/listen", Params: params})
	req, _ := http.NewRequestWithContext(r.ctx, http.MethodPost, r.endpoint, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(proxy.HeaderProtocolVersion, version)
	req.Header.Set(proxy.HeaderMethod, "subscriptions/listen")
	res, err := r.client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		return false
	}
	acknowledged := false
	defer func() {
		if acknowledged {
			r.tools.SetSubscribed(false)
		}
	}()
	for msg, err := range remote.Events(res.Body, proxy.MaxMessageBytes) {
		if err != nil {
			continue
		}
		notification, ok := msg.(*jsonrpc.Request)
		if !ok {
			break // the remote ended the listen
		}
		switch notification.Method {
		case "notifications/subscriptions/acknowledged":
			var params mcp.SubscriptionsAcknowledgedParams
			if json.Unmarshal(notification.Params, &params) != nil || !params.Notifications.ToolsListChanged {
				return false
			}
			acknowledged = true
			r.tools.SetSubscribed(true)
		case "notifications/tools/list_changed":
			r.tools.Changed()
		}
	}
	return acknowledged
}

func (r *remoteConnection) request(ctx context.Context, method string, params json.RawMessage) (json.RawMessage, error) {
	id, _ := jsonrpc.MakeID(rand.Text())
	response := make(chan *jsonrpc.Response, 1)
	r.mu.Lock()
	r.queries[id] = response
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.queries, id); r.mu.Unlock() }()
	if err := r.Connection.Write(ctx, &jsonrpc.Request{ID: id, Method: method, Params: params}); err != nil {
		return nil, err
	}
	select {
	case result := <-response:
		return result.Result, result.Error
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, r.ctx.Err()
	}
}

func (r *remoteConnection) Close() error {
	r.once.Do(func() {
		r.mu.Lock()
		r.closed = true
		calls := r.calls
		r.calls = nil
		notify := r.notifiesCancellation()
		r.mu.Unlock()
		ctx, stop := context.WithTimeout(context.WithoutCancel(r.ctx), 5*time.Second)
		defer stop()
		for id, cancel := range calls {
			if notify {
				params, _ := json.Marshal(&mcp.CancelledParams{RequestID: id.Raw()})
				_ = r.Connection.Write(ctx, &jsonrpc.Request{Method: "notifications/cancelled", Params: params})
			}
			cancel()
		}
		_ = r.Connection.Close()
		r.closeCtx()
		r.cancel()
		r.writes.Wait()
	})
	return nil
}

func (r *remoteConnection) notifiesCancellation() bool {
	return r.client == nil || proxy.IsLegacyVersion(r.version)
}
