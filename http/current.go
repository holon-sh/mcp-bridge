package mcphttp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/holon-sh/mcp-bridge/internal/translate"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ProtocolVersion is the current MCP revision available through [Options].
const ProtocolVersion = proxy.CurrentVersion

const (
	maxQueuedBytes = 16 << 20
	shutdownGrace  = 5 * time.Second
)

type currentBridge struct {
	conn     mcp.Connection
	pinned   bool
	log      io.Writer
	mu       sync.Mutex
	pending  map[string]*call
	queued   int
	err      error
	stopOnce sync.Once
	stopping chan struct{}
	done     chan struct{}

	// discovery answers server/discover for a process that predates it.
	discovery json.RawMessage

	// tools keeps the process's tool listing for checking argument headers.
	// unwatch ends the bridge's own listen for its changes; see watchTools.
	tools   proxy.ToolHeaders
	unwatch context.CancelFunc
}

type call struct {
	id        string
	original  jsonrpc.ID
	progress  json.RawMessage
	messages  chan delivery
	completed bool
}

type delivery struct {
	message jsonrpc.Message
	size    int
}

func startCurrent(ctx context.Context, cmd *exec.Cmd, pinned bool) (*currentBridge, error) {
	conn, err := startProcess(ctx, cmd)
	if err != nil {
		return nil, err
	}
	b := &currentBridge{conn: conn, pinned: pinned, log: conn.log, pending: map[string]*call{}, stopping: make(chan struct{}), done: make(chan struct{})}
	go b.read()
	probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	params, _ := json.Marshal(&mcp.DiscoverParams{Meta: clientMeta()})
	result, err := b.request(probeCtx, proxy.MethodDiscover, params, nil)
	if errors.Is(err, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound}) || errors.Is(err, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams}) {
		// Servers that predate MCP 2026-07-28 reject server/discover: the TypeScript and
		// Go SDKs as an unknown method, the Python SDK as invalid params. After a legacy
		// initialize they answer current requests, ignoring protocol metadata they do
		// not know.
		err = b.initialize(probeCtx)
	} else if err == nil {
		var discovered mcp.DiscoverResult
		err = json.Unmarshal(result, &discovered)
		if err == nil && !slices.Contains(discovered.SupportedVersions, ProtocolVersion) {
			err = proxy.UnsupportedVersion(ProtocolVersion, discovered.SupportedVersions)
		}
		if err == nil && listsChanges(discovered.Capabilities) {
			go b.watchTools()
		}
	}
	if err != nil {
		b.stop(err)
		<-b.done
		return nil, fmt.Errorf("discover MCP server: %w", err)
	}
	return b, nil
}

func listsChanges(capabilities *mcp.ServerCapabilities) bool {
	return capabilities != nil && capabilities.Tools != nil && capabilities.Tools.ListChanged
}

// watchTools keeps a subscriptions/listen stream open for the process's tool
// list changes, so that b.tools can keep a listing until the list changes.
//
// Go SDK servers hold one such subscription per connection, and the bridge's
// clients share its connection: a later listen replaces the subscription, and
// the end of a listen can remove it. So the end of any listen ends the
// bridge's trust in its own, and it listens again. If the process still drops
// the new one, as a Go SDK v1.8.0 server can when it handles the old one's end
// late, b.tools rejects every header that does not match its argument anyway:
// until another listen ends, it could only accept a call that lacks a header
// the tool has newly declared.
func (b *currentBridge) watchTools() {
	params, _ := json.Marshal(&mcp.SubscriptionsListenParams{Meta: clientMeta(), Notifications: &mcp.NotificationSubscriptions{ToolsListChanged: true}})
	for {
		ctx, cancel := context.WithCancel(context.Background())
		b.mu.Lock()
		b.unwatch = cancel
		b.mu.Unlock()
		request := proxy.Request{Message: &jsonrpc.Request{Method: "subscriptions/listen"}}
		_ = json.Unmarshal(params, &request.Params)
		c, err := b.begin(ctx, request, nil)
		if err != nil {
			cancel()
			select {
			case <-time.After(time.Second):
				continue
			case <-b.stopping:
				return
			}
		}
		again := b.watch(ctx, c)
		b.finish(c, true)
		b.listenEnded()
		if !again {
			return
		}
	}
}

// listenEnded records that a subscriptions/listen ended, which may end the
// bridge's own subscription: it stops trusting it, and watchTools listens again.
func (b *currentBridge) listenEnded() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.unwatch != nil {
		b.tools.SetSubscribed(false)
		b.unwatch()
	}
}

// watch reads c, the bridge's own listen, and reports whether to listen
// again: true once another listen ends, which cancels ctx, and false if the
// process ends c or declines tool list changes.
func (b *currentBridge) watch(ctx context.Context, c *call) bool {
	for {
		message, err := b.receive(ctx, c)
		if err != nil {
			return ctx.Err() != nil
		}
		request, ok := message.(*jsonrpc.Request)
		if !ok {
			return false
		}
		if request.Method != "notifications/subscriptions/acknowledged" {
			continue
		}
		var acknowledged mcp.SubscriptionsAcknowledgedParams
		if json.Unmarshal(request.Params, &acknowledged) != nil || !acknowledged.Notifications.ToolsListChanged {
			return false
		}
		b.mu.Lock()
		if ctx.Err() == nil {
			b.tools.SetSubscribed(true)
		}
		b.mu.Unlock()
	}
}

// initialize starts a legacy session with the process and records the discovery
// result the bridge answers on its behalf.
func (b *currentBridge) initialize(ctx context.Context) error {
	versions := mcp.SupportedProtocolVersions()
	params, _ := json.Marshal(&mcp.InitializeParams{
		ProtocolVersion: versions[slices.IndexFunc(versions, proxy.IsLegacyVersion)],
		ClientInfo:      translate.Bridge,
		Capabilities:    &mcp.ClientCapabilities{},
	})
	result, err := b.request(ctx, "initialize", params, nil)
	if err != nil {
		return fmt.Errorf("initialize legacy MCP server: %w", err)
	}
	var initialized mcp.InitializeResult
	_ = json.Unmarshal(result, &initialized)
	// Before MCP 2026-07-28, a server that lists changes notifies every client.
	b.tools.SetSubscribed(listsChanges(initialized.Capabilities))
	b.discovery, _ = json.Marshal(&mcp.DiscoverResult{
		SupportedVersions: []string{ProtocolVersion},
		Capabilities:      translate.Capabilities(initialized.Capabilities),
		Instructions:      initialized.Instructions,
		Meta:              mcp.Meta{mcp.MetaKeyServerInfo: initialized.ServerInfo},
	})
	return b.write(ctx, &jsonrpc.Request{Method: "notifications/initialized"})
}

func clientMeta() mcp.Meta {
	return mcp.Meta{
		mcp.MetaKeyProtocolVersion:    ProtocolVersion,
		mcp.MetaKeyClientInfo:         translate.Bridge,
		mcp.MetaKeyClientCapabilities: map[string]any{},
	}
}

func (b *currentBridge) stop(err error) {
	b.stopOnce.Do(func() {
		b.mu.Lock()
		b.err = err
		b.mu.Unlock()
		close(b.stopping)
		go func() {
			_ = b.conn.Close()
			close(b.done)
		}()
	})
}

func (b *currentBridge) write(ctx context.Context, msg jsonrpc.Message) error {
	select {
	case <-b.stopping:
		return errors.New("MCP process stopped")
	default:
	}
	err := b.conn.Write(ctx, msg)
	if err != nil && ctx.Err() == nil {
		b.stop(fmt.Errorf("write MCP message: %w", err))
	}
	return err
}

// traceContextKeys are the W3C trace context headers, which a stdio process can
// only read from params._meta (SEP-414).
var traceContextKeys = []string{"traceparent", "tracestate", "baggage"}

// begin forwards a call to the process. header is the HTTP request the call
// serves, or nil for the bridge's own requests.
func (b *currentBridge) begin(ctx context.Context, request proxy.Request, header http.Header) (*call, error) {
	req, params, meta := request.Message, request.Params, request.Meta
	c := &call{id: rand.Text(), original: req.ID, progress: meta["progressToken"], messages: make(chan delivery, 8)}
	if c.progress != nil {
		meta["progressToken"], _ = json.Marshal(c.id)
		params["_meta"], _ = json.Marshal(meta)
	}
	// A request that carries trace context in its headers replaces any in _meta.
	if header.Get("Traceparent") != "" {
		if meta == nil {
			meta = map[string]json.RawMessage{}
		}
		for _, key := range traceContextKeys {
			delete(meta, key)
			if values := header.Values(key); len(values) > 0 {
				meta[key], _ = json.Marshal(strings.Join(values, ","))
			}
		}
		if params == nil {
			params = map[string]json.RawMessage{}
		}
		params["_meta"], _ = json.Marshal(meta)
	}
	raw, _ := json.Marshal(params)
	id, _ := jsonrpc.MakeID(c.id)
	b.mu.Lock()
	if len(b.pending) >= proxy.MaxRequests {
		b.mu.Unlock()
		return nil, errors.New("too many concurrent MCP requests")
	}
	b.pending[c.id] = c
	b.mu.Unlock()
	if req.Method == proxy.MethodDiscover && b.discovery != nil {
		b.route(&jsonrpc.Response{ID: id, Result: b.discovery})
		return c, nil
	}
	if err := b.write(ctx, &jsonrpc.Request{ID: id, Method: req.Method, Params: raw}); err != nil {
		b.finish(c, false)
		return nil, err
	}
	return c, nil
}

func (b *currentBridge) finish(c *call, cancel bool) {
	b.mu.Lock()
	cancel = cancel && !c.completed
	delete(b.pending, c.id)
	for {
		select {
		case message := <-c.messages:
			b.queued -= message.size
		default:
			b.mu.Unlock()
			if cancel {
				raw, _ := json.Marshal(&mcp.CancelledParams{RequestID: c.id, Reason: "HTTP request closed"})
				_ = b.write(context.Background(), &jsonrpc.Request{Method: "notifications/cancelled", Params: raw})
			}
			return
		}
	}
}

func (b *currentBridge) receive(ctx context.Context, c *call) (jsonrpc.Message, error) {
	select {
	case d := <-c.messages:
		b.mu.Lock()
		b.queued -= d.size
		b.mu.Unlock()
		return d.message, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.stopping:
		return nil, errors.New("MCP process stopped")
	}
}

func (b *currentBridge) request(ctx context.Context, method string, params json.RawMessage, header http.Header) (json.RawMessage, error) {
	request := proxy.Request{Message: &jsonrpc.Request{Method: method}}
	_ = json.Unmarshal(params, &request.Params)
	_ = json.Unmarshal(request.Params["_meta"], &request.Meta)
	c, err := b.begin(ctx, request, header)
	if err != nil {
		return nil, err
	}
	defer b.finish(c, true)
	for {
		message, err := b.receive(ctx, c)
		if err != nil {
			return nil, err
		}
		if response, ok := message.(*jsonrpc.Response); ok {
			return response.Result, response.Error
		}
	}
}

func (b *currentBridge) read() {
	for {
		msg, err := b.conn.Read(context.Background())
		if err != nil {
			b.stop(fmt.Errorf("read MCP stdout: %w", err))
			return
		}
		if req, ok := msg.(*jsonrpc.Request); ok && req.IsCall() {
			b.stop(errors.New("upstream sent a server request unsupported by MCP 2026-07-28"))
			return
		}
		b.route(msg)
	}
}

func (b *currentBridge) route(msg jsonrpc.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var c *call
	switch message := msg.(type) {
	case *jsonrpc.Response:
		id, _ := message.ID.Raw().(string)
		c = b.pending[id]
		if c != nil {
			message.ID = c.original
			c.completed = true
		}
		if result := translate.Result(message.Result); result != nil {
			message.Result = result
		}
	case *jsonrpc.Request:
		var params, meta map[string]json.RawMessage
		_ = json.Unmarshal(message.Params, &params)
		_ = json.Unmarshal(params["_meta"], &meta)
		var id string
		switch message.Method {
		case "notifications/progress":
			_ = json.Unmarshal(params["progressToken"], &id)
			c = b.pending[id]
			if c != nil && c.progress != nil {
				params["progressToken"] = c.progress
			} else {
				c = nil
			}
		case "notifications/cancelled":
			_ = json.Unmarshal(params["requestId"], &id)
			c = b.pending[id]
			if c != nil {
				params["requestId"], _ = json.Marshal(c.original.Raw())
				c.completed = true
			}
		default:
			_ = json.Unmarshal(meta[mcp.MetaKeySubscriptionID], &id)
			c = b.pending[id]
			if c != nil {
				meta[mcp.MetaKeySubscriptionID], _ = json.Marshal(c.original.Raw())
				params["_meta"], _ = json.Marshal(meta)
			}
		}
		message.Params, _ = json.Marshal(params)
		// The bridge reads every tool list change, whichever listen it is for.
		if message.Method == "notifications/tools/list_changed" {
			b.tools.Changed()
			if c == nil {
				return
			}
		}
	}
	if c == nil {
		_, _ = fmt.Fprintln(b.log, "mcp-bridge: discarded uncorrelated upstream message")
		return
	}
	data, _ := jsonrpc.EncodeMessage(msg)
	if b.queued+len(data) > maxQueuedBytes {
		go b.stop(errors.New("MCP output buffer limit exceeded"))
		return
	}
	select {
	case c.messages <- delivery{message: msg, size: len(data)}:
		b.queued += len(data)
	default:
		go b.stop(errors.New("MCP consumer too slow"))
	}
}
