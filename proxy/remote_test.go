package proxy_test

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	mcphttp "github.com/holon-sh/mcp-bridge/http"
	"github.com/holon-sh/mcp-bridge/internal/remote"
	"github.com/holon-sh/mcp-bridge/internal/testutil"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestNativeDiscoveryStreams(t *testing.T) {
	const events = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"supportedVersions\":[\"2026-07-28\"]}}\n\n"
	var buffered atomic.Bool
	transport := proxy.NewRemoteTransport(remote.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}},
			Body: io.NopCloser(io.MultiReader(strings.NewReader(events), readerFunc(func([]byte) (int, error) {
				buffered.Store(true)
				return 0, io.EOF
			}))),
		}, nil
	}))
	notifications, _ := http.NewRequest(http.MethodGet, "https://example.com", nil)
	for _, r := range []*http.Request{legacyRequest(t, "https://example.com", "server/discover", "alice"), notifications} {
		buffered.Store(false)
		response, err := transport.RoundTrip(r)
		if err != nil || buffered.Load() {
			t.Fatalf("%s stream was buffered: %v", r.Method, err)
		}
		if body, err := io.ReadAll(response.Body); string(body) != events || err != nil {
			t.Fatalf("%s stream was not passed through: %q, %v", r.Method, body, err)
		}
	}
}

func legacyTestTransport(t *testing.T, handler http.HandlerFunc) (http.RoundTripper, string) {
	t.Helper()
	upstream := httptest.NewTLSServer(handler)
	t.Cleanup(upstream.Close)
	return proxy.NewRemoteTransport(upstream.Client().Transport), upstream.URL
}

func legacyTestRejectCurrent(handler http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Mcp-Protocol-Version") == proxy.CurrentVersion {
			req, ok := mcphttp.ReadMessage(w, r, mcp.DefaultMaxLineLength).(*jsonrpc.Request)
			if !ok {
				return
			}
			if req.Method == "server/discover" {
				mcphttp.WriteError(w, http.StatusOK, req.ID, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "method not found"})
				return
			}
			if req.Method != "notifications/initialized" {
				mcphttp.WriteError(w, http.StatusBadRequest, req.ID, proxy.UnsupportedVersion(proxy.CurrentVersion, []string{"2025-06-18"}))
				return
			}
		}
		handler.ServeHTTP(w, r)
	}
}

func legacyTestProvider(version string, call func(http.ResponseWriter, *http.Request, *jsonrpc.Request)) http.HandlerFunc {
	return legacyTestRejectCurrent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		req, ok := mcphttp.ReadMessage(w, r, mcp.DefaultMaxLineLength).(*jsonrpc.Request)
		if !ok {
			return
		}
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID.Raw(),
				"result": &mcp.InitializeResult{
					ProtocolVersion: version, ServerInfo: &mcp.Implementation{Name: "legacy", Version: "1"},
					Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
				},
			})
		case "notifications/initialized", "notifications/cancelled":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			call(w, r, req)
		default:
			http.NotFound(w, r)
		}
	}))
}

func legacyRequest(t *testing.T, endpoint, method, token string) *http.Request {
	t.Helper()
	params := map[string]any{"_meta": map[string]any{
		"workspace.example/request": "retained",
		"progressToken":             "stateless-progress",
	}}
	if method == "tools/call" {
		params["name"] = "profile"
		params["arguments"] = json.RawMessage(`{"format":"concise","number":9007199254740993}`)
	}
	r := testutil.Request(t, method, params)
	r.URL.Scheme, r.URL.Host = "https", strings.TrimPrefix(endpoint, "https://")
	r.GetBody = nil
	r.Header.Set("Authorization", "Bearer "+token)
	return r
}

func TestLegacyCompatibility(t *testing.T) {
	var created, executed, deleted atomic.Int32
	check := func(req mcp.Request) {
		executed.Add(1)
		caps := req.GetSession().(*mcp.ServerSession).InitializeParams().Capabilities
		if !reflect.DeepEqual(caps, &mcp.ClientCapabilities{}) {
			t.Error("advertised unsupported client capabilities")
		}
		if !reflect.DeepEqual(req.GetParams().GetMeta(), map[string]any{"workspace.example/request": "retained"}) {
			t.Errorf("incorrect metadata translation: %v", req.GetParams().GetMeta())
		}
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "legacy", Version: "1"}, &mcp.ServerOptions{
		SupportedProtocolVersions: []string{"2025-06-18"},
		GetSessionID:              func() string { return strconv.Itoa(int(created.Add(1))) },
		Instructions:              "Use profile to inspect the authenticated account.",
		Capabilities: &mcp.ServerCapabilities{
			Tools:     &mcp.ToolCapabilities{ListChanged: true},
			Resources: &mcp.ResourceCapabilities{Subscribe: true},
		},
	})
	t.Cleanup(func() {
		for session := range server.Sessions() {
			session.Close()
		}
	})
	tool := &mcp.Tool{
		Name:        "profile",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"format": map[string]any{"type": "string", "enum": []string{"concise"}}}},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
	server.AddTool(tool, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		check(req)
		var arguments struct {
			Format string
			Number json.Number
		}
		if json.Unmarshal(req.Params.Arguments, &arguments) != nil || arguments.Format != "concise" || arguments.Number != "9007199254740993" {
			t.Error("tool arguments changed")
		}
		owner := req.Extra.Header.Get("Authorization")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: owner}}, IsError: true,
			StructuredContent: map[string]any{"owner": owner},
		}, nil
	})
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			for _, key := range []string{"Mcp-Method", "Mcp-Name", "Mcp-Param-Workspace"} {
				if req.GetExtra().Header.Get(key) != "" {
					t.Errorf("retained stateless header %s", key)
				}
			}
			if method == "tools/list" {
				check(req)
				return &mcp.ListToolsResult{
					Tools:      []*mcp.Tool{tool},
					NextCursor: "next-page",
				}, nil
			}
			return next(ctx, method, req)
		}
	})
	authenticate := auth.RequireBearerToken(func(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
		return &auth.TokenInfo{UserID: token}, nil
	}, &auth.RequireBearerTokenOptions{AllowMissingExpiration: true})
	provider := legacyTestRejectCurrent(authenticate(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{JSONResponse: true})))
	transport, endpoint := legacyTestTransport(t, func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		provider.ServeHTTP(recorder, r)
		if r.Method == http.MethodDelete && recorder.Code == http.StatusNoContent {
			deleted.Add(1)
		}
		maps.Copy(w.Header(), recorder.Header())
		w.Header().Del("Content-Length")
		w.Header().Set("Set-Cookie", "must-not-leak=1")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(recorder.Code)
		compressed := gzip.NewWriter(w)
		compressed.Write(recorder.Body.Bytes())
		compressed.Close()
	})
	var workers sync.WaitGroup
	for _, tc := range []struct{ method, result string }{
		{"server/discover", `{"supportedVersions":["2026-07-28"],"capabilities":{"tools":{}},"instructions":"Use profile to inspect the authenticated account.","_meta":{"io.modelcontextprotocol/serverInfo":{"name":"legacy","version":"1"}},"resultType":"complete","cacheScope":"private","ttlMs":0}`},
		{"tools/list", `{"tools":[{"name":"profile","inputSchema":{"type":"object","properties":{"format":{"type":"string","enum":["concise"]}}},"annotations":{"readOnlyHint":true,"idempotentHint":false}}],"nextCursor":"next-page","resultType":"complete","cacheScope":"private","ttlMs":0}`},
		{"tools/call", `{"content":[{"type":"text","text":"$OWNER"}],"structuredContent":{"owner":"$OWNER"},"isError":true,"resultType":"complete","cacheScope":"private","ttlMs":0}`},
	} {
		for _, owner := range []string{"alice", "bob"} {
			workers.Go(func() {
				r := legacyRequest(t, endpoint, tc.method, owner)
				r.Header.Set("Mcp-Session-Id", "untrusted")
				r.Header.Set("Mcp-Param-Workspace", "untrusted")
				r.Header.Set("Accept-Encoding", "gzip")
				response, err := transport.RoundTrip(r)
				if err != nil {
					t.Error(err)
					return
				}
				defer response.Body.Close()
				var reply, want map[string]any
				_ = json.Unmarshal([]byte(strings.ReplaceAll(`{"jsonrpc":"2.0","id":1,"result":`+tc.result+`}`, "$OWNER", "Bearer "+owner)), &want)
				if err := json.NewDecoder(response.Body).Decode(&reply); err != nil {
					t.Error(err)
					return
				}
				if response.StatusCode != 200 || !reflect.DeepEqual(reply, want) {
					t.Errorf("%s: HTTP %d, got %+v, want %+v", tc.method, response.StatusCode, reply, want)
				}
				if response.Header.Get("Set-Cookie") != "" || response.Header.Get("Mcp-Session-Id") != "" {
					t.Error("leaked legacy state")
				}
			})
		}
	}
	workers.Wait()
	if created.Load() == 0 || deleted.Load() != created.Load() || executed.Load() != 4 {
		t.Fatalf("session lifecycle: created=%d executed=%d deleted=%d", created.Load(), executed.Load(), deleted.Load())
	}
}

func TestLegacyServerAnswers(t *testing.T) {
	const discovery = `{"jsonrpc":"2.0","id":1,"result":{"supportedVersions":["2026-07-28"],"capabilities":{"tools":{}},"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"legacy","version":"1"}},"resultType":"complete","cacheScope":"private","ttlMs":0}}`
	for _, tc := range []struct {
		name   string
		method string
		status int
		media  string
		body   string
		want   string
		legacy bool
	}{
		{name: "TypeScript SDK rejection", status: 400, legacy: true, body: `{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: Unsupported protocol version: 2026-07-28 (supported versions: 2025-11-25, 2025-06-18)"},"id":null}`},
		{name: "plain rejection", status: 400, legacy: true, media: "text/plain; charset=utf-8", body: "Bad Request: Unsupported protocol version"},
		{
			name: "streamed discovery rejection", method: "server/discover", status: 200, legacy: true, media: "text/event-stream",
			body: "id: 0\ndata:\n\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/message\",\"params\":{\"level\":\"info\",\"data\":\"starting\"}}\n\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32601,\"message\":\"server/discover\"}}\n\n",
			want: discovery,
		},
		{name: "plain-text discovery method not found", method: "server/discover", status: 404, media: "text/plain;charset=UTF-8", legacy: true, want: discovery, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`},
		{name: "discovery method not allowed", method: "server/discover", status: 405, legacy: true, want: discovery, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not supported"}}`},
		{name: "missing endpoint", method: "server/discover", status: 404, media: "text/plain", body: "Not Found"},
		{name: "method not allowed on call", status: 405, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not supported"}}`},
		{name: "unknown tool", status: 400, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Unknown tool: profile"}}`},
		{name: "discovery authentication", method: "server/discover", status: 401, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`},
		{
			name: "legacy result", status: 200, body: `{"jsonrpc":"2.0","id":1,"result":{"content":[]}}`,
			want: `{"jsonrpc":"2.0","id":1,"result":{"cacheScope":"private","content":[],"resultType":"complete","ttlMs":0}}`,
		},
		{name: "native discovery", method: "server/discover", status: 200, body: `{"jsonrpc":"2.0","id":1,"result":{"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":{"resources":{},"tools":{"listChanged":true}}}}`},
		{name: "oversized ordinary answer", status: 200, body: strings.Repeat("ordinary upstream answer", mcp.DefaultMaxLineLength/10)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, executions atomic.Int32
			provider := legacyTestProvider("2025-06-18", func(w http.ResponseWriter, _ *http.Request, req *jsonrpc.Request) {
				executions.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0", "id": req.ID.Raw(), "result": &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "legacy"}}},
				})
			})
			transport, endpoint := legacyTestTransport(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Mcp-Protocol-Version") != proxy.CurrentVersion {
					provider.ServeHTTP(w, r)
					return
				}
				calls.Add(1)
				w.Header().Set("Content-Type", cmp.Or(tc.media, "application/json"))
				w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="https://provider.example/metadata"`)
				w.Header().Set("Retry-After", "30")
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			r := legacyRequest(t, endpoint, cmp.Or(tc.method, "tools/call"), "alice")
			response, err := transport.RoundTrip(r)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if tc.legacy {
				var got, want any
				_ = json.Unmarshal(body, &got)
				_ = json.Unmarshal([]byte(cmp.Or(tc.want, `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"legacy"}],"resultType":"complete","cacheScope":"private","ttlMs":0}}`)), &want)
				if err != nil || response.StatusCode != 200 || !reflect.DeepEqual(got, want) || calls.Load() != 1 || executions.Load() > 1 {
					t.Fatalf("not asked once in a legacy session: %d %s, calls %d, executions %d, error %v", response.StatusCode, body, calls.Load(), executions.Load(), err)
				}
				return
			}
			if err != nil || response.StatusCode != tc.status || string(body) != cmp.Or(tc.want, tc.body) || calls.Load() != 1 || executions.Load() != 0 || response.Header.Get("Retry-After") != "30" || response.Header.Get("WWW-Authenticate") != `Bearer resource_metadata="https://provider.example/metadata"` {
				t.Fatalf("unexpected retry or response: %d, calls %d, executions %d, error %v", response.StatusCode, calls.Load(), executions.Load(), err)
			}
		})
	}
}

func TestLegacyCancellationDoesNotReplayTool(t *testing.T) {
	cancelled := make(chan struct{})
	var executions atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	transport, endpoint := legacyTestTransport(t, legacyTestProvider("2025-06-18", func(_ http.ResponseWriter, r *http.Request, _ *jsonrpc.Request) {
		if executions.Add(1) != 1 {
			t.Error("cancelled tool was replayed")
			return
		}
		cancel()
		<-r.Context().Done()
		close(cancelled)
	}))
	response, err := transport.RoundTrip(legacyRequest(t, endpoint, "tools/call", "alice").WithContext(ctx))
	if response != nil {
		response.Body.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	<-cancelled
}

func TestLegacyFailuresDoNotReplayTools(t *testing.T) {
	var executions atomic.Int32
	transport, endpoint := legacyTestTransport(t, legacyTestProvider("2025-06-18", func(w http.ResponseWriter, _ *http.Request, req *jsonrpc.Request) {
		executions.Add(1)
		mcphttp.WriteError(w, http.StatusOK, req.ID, &jsonrpc.Error{
			Code: -32603, Message: "tool execution failed", Data: json.RawMessage(`{"detail":"preserved"}`),
		})
	}))
	response, err := transport.RoundTrip(legacyRequest(t, endpoint, "tools/call", "alice"))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var reply struct {
		ID    int
		Error *struct {
			Code int
			Data struct{ Detail string }
		}
	}
	if json.NewDecoder(response.Body).Decode(&reply) != nil || response.StatusCode != 200 || reply.ID != 1 || reply.Error == nil ||
		reply.Error.Code != -32603 || reply.Error.Data.Detail != "preserved" || executions.Load() != 1 {
		t.Fatalf("lost RPC failure or replayed tool: %+v, %d executions", reply, executions.Load())
	}
}

func TestLegacyHTTPRejections(t *testing.T) {
	for _, tc := range []struct {
		stage, body string
		status      int
	}{
		{stage: "initialize", status: 401, body: `{"error":"invalid_token"}`},
		{stage: "tools/call", status: 503, body: strings.Repeat("unavailable", mcp.DefaultMaxLineLength/10)},
		{stage: "tools/call", status: 307},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.stage, tc.status), func(t *testing.T) {
			var calls atomic.Int32
			provider := legacyTestProvider("2025-06-18", func(http.ResponseWriter, *http.Request, *jsonrpc.Request) { calls.Add(1) })
			transport, endpoint := legacyTestTransport(t, func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				message, _ := jsonrpc.DecodeMessage(body)
				if request, ok := message.(*jsonrpc.Request); !ok || request.Method != tc.stage || r.Header.Get("Mcp-Protocol-Version") == proxy.CurrentVersion {
					provider.ServeHTTP(w, r)
					return
				}
				calls.Add(1)
				for key, value := range map[string]string{"WWW-Authenticate": "Bearer", "Retry-After": "10", "Location": "/moved", "Set-Cookie": "session=1", "Mcp-Session-Id": "1"} {
					w.Header().Set(key, value)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			response, err := transport.RoundTrip(legacyRequest(t, endpoint, "tools/call", "alice"))
			if tc.status < 400 {
				if err == nil {
					t.Fatalf("returned redirect %d", response.StatusCode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, _ := io.ReadAll(response.Body)
			if response.StatusCode != tc.status || string(body) != tc.body || response.Header.Get("Retry-After") != "10" || response.Header.Get("WWW-Authenticate") != "Bearer" ||
				response.Header.Get("Set-Cookie") != "" || response.Header.Get("Mcp-Session-Id") != "" || calls.Load() != 1 {
				t.Fatalf("rejection lost or replayed: status %d, body %.40s, headers %v, calls %d", response.StatusCode, body, response.Header, calls.Load())
			}
		})
	}
}
