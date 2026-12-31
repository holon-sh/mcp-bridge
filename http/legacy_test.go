package mcphttp_test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	mcphttp "github.com/holon-sh/mcp-bridge/http"
	"github.com/holon-sh/mcp-bridge/internal/remote"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestLegacyClients(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "board", Version: "2"}, &mcp.ServerOptions{
		SupportedProtocolVersions: []string{proxy.CurrentVersion},
		Instructions:              "Draw on the board.",
		Capabilities:              &mcp.ServerCapabilities{Extensions: map[string]any{"io.modelcontextprotocol/ui": map[string]any{}, "example/other": map[string]any{}}},
	})
	schema := json.RawMessage(`{"type":"object","properties":{"tenant":{"type":"string","x-mcp-header":"Tenant"},"region":{"type":"string","x-mcp-header":"Region"}}}`)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: schema},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if req.Params.Meta["progressToken"] != "call" || !bytes.Contains(req.Params.Arguments, []byte("9007199254740993")) {
				return nil, errors.New("changed request params")
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: req.Extra.Header.Get("Authorization")}}}, nil
		})
	server.AddResource(&mcp.Resource{URI: "ui://board/view.html", Name: "view"}, func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "ui://board/view.html", Text: "<html></html>"}}}, nil
	})
	current := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	bridge := httptest.NewServer(mcphttp.WithLegacyClients(current, proxy.MaxMessageBytes, func(*http.Request, proxy.Request) (json.RawMessage, error) { return schema, nil }))
	defer bridge.Close()
	for _, version := range []string{"2025-03-26", "2025-06-18", "2025-11-25"} {
		t.Run(version, func(t *testing.T) {
			transport := remote.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("Mcp-Session-Id") != "" {
					t.Error("bridge allocated a persistent session")
				}
				r = r.Clone(r.Context())
				r.Header.Set("Authorization", "Bearer "+version)
				r.Header.Set("Mcp-Method", "forged")
				r.Header.Set("Mcp-Name", "forged")
				r.Header.Set("Mcp-Param-Tenant", "forged")
				r.Header.Set("Mcp-Param-Region", "forged")
				return bridge.Client().Transport.RoundTrip(r)
			})
			client := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, nil)
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: bridge.URL, HTTPClient: &http.Client{Transport: transport}}, &mcp.ClientSessionOptions{ProtocolVersion: version})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			initialized := session.InitializeResult()
			caps := initialized.Capabilities
			if initialized.ProtocolVersion != version || initialized.ServerInfo.Name != "board" || initialized.Instructions != "Draw on the board." ||
				caps.Tools == nil || caps.Resources == nil || caps.Logging != nil ||
				!reflect.DeepEqual(caps.Extensions, map[string]any{"io.modelcontextprotocol/ui": map[string]any{}}) {
				t.Fatalf("initialize = %+v %+v", initialized, caps)
			}
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Meta: mcp.Meta{"progressToken": "call"}, Name: "echo", Arguments: json.RawMessage(`{"tenant":"公司","number":9007199254740993}`)})
			if err != nil || result.IsError || result.Content[0].(*mcp.TextContent).Text != "Bearer "+version {
				t.Fatalf("call = %+v, %v", result, err)
			}
			var wire *jsonrpc.Error
			if _, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"tenant": 1.5}}); !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInvalidParams {
				t.Fatalf("invalid header argument = %v", err)
			}
			if view, err := session.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: "ui://board/view.html"}); err != nil || view.Contents[0].Text != "<html></html>" {
				t.Fatalf("view = %+v, %v", view, err)
			}
		})
	}
}

func TestLegacyClientsEvents(t *testing.T) {
	cancelled, begun := make(chan struct{}), make(chan struct{})
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.Header.Get("Mcp-Method") {
		case "server/discover":
			io.WriteString(w, `data: {"jsonrpc":"2.0","id":1,"result":{"supportedVersions":["2026-07-28"],"capabilities":{"events":{"listChanged":true},"extensions":{"io.modelcontextprotocol/events":{"listChanged":true}}}}}`+"\n\n")
		case "events/stream":
			if name := r.Header.Get("Mcp-Name"); name != "board.changed" {
				t.Errorf("Mcp-Name = %q", name)
			}
			io.WriteString(w, `data: {"jsonrpc":"2.0","method":"notifications/events/active","params":{"cursor":null}}`+"\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(cancelled)
		case "tools/call":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"begun`)
			w.(http.Flusher).Flush()
			select {
			case <-begun:
				io.WriteString(w, ` ended"}]}}`)
			case <-time.After(10 * time.Second):
			}
		}
	})
	bridge := httptest.NewServer(mcphttp.WithLegacyClients(upstream, proxy.MaxMessageBytes, func(*http.Request, proxy.Request) (json.RawMessage, error) { return nil, nil }))
	defer bridge.Close()
	post := func(ctx context.Context, body string) *http.Response {
		r, _ := http.NewRequestWithContext(ctx, "POST", bridge.URL, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		r.Header.Set("Mcp-Protocol-Version", "2025-11-25")
		response, err := bridge.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		return response
	}
	var initialized struct {
		Result struct {
			Capabilities map[string]any `json:"capabilities"`
		} `json:"result"`
	}
	json.NewDecoder(post(t.Context(), `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`).Body).Decode(&initialized)
	if want := map[string]any{"events": map[string]any{}, "extensions": map[string]any{"io.modelcontextprotocol/events": map[string]any{}}}; !reflect.DeepEqual(initialized.Result.Capabilities, want) {
		t.Fatalf("capabilities = %v", initialized.Result.Capabilities)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stream := post(ctx, `{"jsonrpc":"2.0","id":2,"method":"events/stream","params":{"name":"board.changed","arguments":{},"cursor":null}}`)
	if line, err := bufio.NewReader(stream.Body).ReadString('\n'); !strings.Contains(line, "notifications/events/active") {
		t.Fatalf("first frame = %q, %v", line, err)
	}
	cancel()
	<-cancelled
	result := bufio.NewReader(post(t.Context(), `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"draw"}}`).Body)
	if text, err := result.ReadString('b'); err != nil {
		t.Fatalf("the result did not begin before it ended: %q, %v", text, err)
	}
	close(begun)
	if text, err := io.ReadAll(result); string(text) != `egun ended"}]}}` {
		t.Fatalf("rest of the result = %q, %v", text, err)
	}
}

func TestLegacyClientsBoundaries(t *testing.T) {
	call := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}`
	initialize := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`
	long := strings.Repeat("x", 1<<10)
	for _, tc := range []struct {
		name, version, method, body, origin, contentType, challenge, reply, want string
		upstream, status                                                         int
	}{
		{name: "current request", method: "POST", version: proxy.CurrentVersion, body: `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}`, reply: "unread", want: "unread", status: http.StatusTeapot},
		{name: "GET", method: "GET", status: 405},
		{name: "ping", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"ping"}`, status: 200},
		{name: "foreign origin", method: "POST", origin: "https://other.example", status: 403},
		{name: "too large", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"pad":"` + strings.Repeat("x", 1<<10) + `"}}`, status: 413},
		{name: "null params", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":null}`, status: 400},
		{name: "authorization challenge", method: "POST", version: "2025-06-18", body: call, upstream: 401, challenge: `Bearer resource_metadata="https://example.test/metadata"`, reply: `{"error":"login required"}`, want: `{"error":"login required"}`, status: 401},
		{name: "JSON-RPC error", method: "POST", version: "2025-06-18", body: call, upstream: 200, reply: `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"session inactive","data":{"retry":false}}}`, want: `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"session inactive","data":{"retry":false}}}`, status: 200},
		{name: "rewritten result", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`, upstream: 200, reply: `{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"list","outputSchema":{"type":"array"}}]}}`, want: `{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"list"}]}}`, status: 200},
		{name: "rewritten stream", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`, upstream: 200, contentType: "text/event-stream",
			reply: ": connected\n\nid: 0\ndata:\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\r\n: keepalive\r\ndata: \"result\":{\"tools\":[{\"name\":\"list\",\"outputSchema\":{\"type\":\"array\"}}]}}\r\n\r\n",
			want:  ": connected\n\nid: 0\ndata:\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"tools\":[{\"name\":\"list\"}]}}\r\n\r\n", status: 200},
		{name: "output that is not an object", method: "POST", version: "2025-06-18", body: call, upstream: 200,
			reply: `{"jsonrpc":"2.0","id":1,"result":{"content":[],"structuredContent":["\"` + long + `"]}}`,
			want:  `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[\"\\\"` + long + `\"]"}]}}`, status: 200},
		{name: "output before its content", method: "POST", version: "2025-06-18", body: call, upstream: 200,
			reply: `{"jsonrpc":"2.0","id":1,"result":{"structuredContent":[1],"\u0063ontent":[{"type":"text","text":"` + long + `"}]}}`,
			want:  `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"` + long + `"}]}}`, status: 200},
		{name: "output over the limit before its content", method: "POST", version: "2025-06-18", body: call, upstream: 200,
			reply: `{"jsonrpc":"2.0","id":1,"result":{"structuredContent":["` + long + `"],"content":[]}}`,
			want:  `{"jsonrpc":"2.0","id":1,"result":`, status: 200},
		{name: "schema over the limit", method: "POST", version: "2025-06-18", body: `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`, upstream: 200,
			reply: `{"jsonrpc":"2.0","id":1,"result":{"tools":[{"outputSchema":{"type":"object","title":"` + long + `"},"name":"a"},{"name":"b","outputSchema":{"type":"object"}}]}}`,
			want:  `{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"a"},{"name":"b","outputSchema":{"type":"object"}}]}}`, status: 200},
		{name: "discovery over the limit", method: "POST", body: initialize, upstream: 200,
			reply: `{"jsonrpc":"2.0","id":1,"result":{"supportedVersions":["2026-07-28"],"capabilities":{},"instructions":"` + long + `"}}`, status: 502},
		{name: "unreadable discovery", method: "POST", body: initialize, upstream: 200, contentType: "text/event-stream", reply: "event: message\n\n", status: 502},
		{name: "discovery split across data fields", method: "POST", body: initialize, upstream: 200, contentType: "text/event-stream",
			reply: "event: message\ndata: {\"jsonrpc\":\"2.0\",\ndata: \"id\":1,\"result\":{\"supportedVersions\":[\"2026-07-28\"],\"capabilities\":{\"tools\":{}}}}\n\n", status: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", cmp.Or(tc.contentType, "application/json"))
				w.Header().Set("WWW-Authenticate", tc.challenge)
				w.Header().Set("Content-Length", strconv.Itoa(len(tc.reply)))
				if status := cmp.Or(tc.upstream, http.StatusTeapot); status != http.StatusOK {
					w.WriteHeader(status)
				} else if tc.contentType == "text/event-stream" {
					w.(http.Flusher).Flush()
				}
				for i := range len(tc.reply) {
					if _, err := io.WriteString(w, tc.reply[i:i+1]); err != nil {
						return
					}
				}
			})
			handler := mcphttp.WithLegacyClients(upstream, 1<<10, func(*http.Request, proxy.Request) (json.RawMessage, error) { return nil, nil })
			r := httptest.NewRequest(tc.method, "https://example.test/mcp", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Accept", "application/json, text/event-stream")
			r.Header.Set("Mcp-Protocol-Version", tc.version)
			r.Header.Set("Origin", tc.origin)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.status || w.Header().Get("WWW-Authenticate") != tc.challenge || tc.want != "" && w.Body.String() != tc.want {
				t.Fatalf("response = %d %v %s", w.Code, w.Header(), w.Body.String())
			}
			if length := w.Result().ContentLength; length >= 0 && length != int64(w.Body.Len()) {
				t.Fatalf("Content-Length = %d for a body of %d bytes", length, w.Body.Len())
			}
		})
	}
}
