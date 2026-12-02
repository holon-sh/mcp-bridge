package mcphttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	mcphttp "github.com/holon-sh/mcp-bridge/http"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestSearch(t *testing.T) {
	for _, test := range []struct {
		name  string
		cache mcp.Cacheable
		lists int64
	}{
		{"a public list with a lifetime is read once", mcp.Cacheable{TTLMs: 60000}, 1},
		{"a private list is read for each request", mcp.Cacheable{TTLMs: 60000, CacheScope: "private"}, 5},
		{"a list without a lifetime is read for each request", mcp.Cacheable{}, 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := mcp.NewServer(&mcp.Implementation{Name: "shop", Version: "1"}, &mcp.ServerOptions{SupportedProtocolVersions: []string{proxy.CurrentVersion}})
			schema := json.RawMessage(`{"type":"object","properties":{"tenant":{"type":"string","x-mcp-header":"Tenant"},"name":{"type":"string"}}}`)
			server.AddTool(&mcp.Tool{Name: "create_customer", Title: "Create a customer", InputSchema: schema},
				func(_ context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					var arguments map[string]any
					_ = json.Unmarshal(request.Params.Arguments, &arguments)
					arguments["header"] = request.Extra.Header.Get("Mcp-Param-Tenant")
					return &mcp.CallToolResult{StructuredContent: arguments}, nil
				})
			for _, tool := range []*mcp.Tool{
				{Name: "list_customers", Description: "Lists customers."},
				{Name: "charge_refund", Description: "Refunds a charge to a customer."},
			} {
				tool.InputSchema = json.RawMessage(`{"type":"object"}`)
				server.AddTool(tool, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{Content: []mcp.Content{}}, nil
				})
			}
			server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
				return func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
					result, err := next(ctx, method, request)
					if listed, ok := result.(*mcp.ListToolsResult); ok {
						listed.Cacheable = test.cache
					}
					return result, err
				}
			})
			var lists atomic.Int64
			tools := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
			bridge := httptest.NewServer(mcphttp.WithSearch(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(proxy.HeaderMethod) == proxy.MethodListTools {
					lists.Add(1)
				}
				tools.ServeHTTP(w, r)
			}), proxy.MaxMessageBytes))
			defer bridge.Close()
			session, err := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, nil).
				Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: bridge.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			listed, err := session.ListTools(t.Context(), nil)
			var names []string
			for _, tool := range listed.Tools {
				names = append(names, tool.Name)
			}
			if err != nil || !reflect.DeepEqual(names, []string{"call", "describe", "search"}) {
				t.Fatalf("tools/list = %v, %v", names, err)
			}
			structured := func(name string, arguments any) any {
				t.Helper()
				result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: arguments})
				if err != nil || result.IsError {
					t.Fatalf("%s = %+v, %v", name, result, err)
				}
				return result.StructuredContent
			}
			found := structured("search", map[string]any{"query": "Customer"}).(map[string]any)["tools"]
			if want := []any{
				map[string]any{"name": "list_customers", "description": "Lists customers."},
				map[string]any{"name": "create_customer", "title": "Create a customer"},
				map[string]any{"name": "charge_refund", "description": "Refunds a charge to a customer."},
			}; !reflect.DeepEqual(found, want) {
				t.Fatalf("search = %v, want the tools that name customers first, the shorter name first", found)
			}
			described := structured("describe", map[string]any{"names": []string{"create_customer"}}).(map[string]any)["tools"].([]any)
			if definition := described[0].(map[string]any); len(described) != 1 || definition["name"] != "create_customer" || definition["inputSchema"] == nil {
				t.Fatalf("describe = %v", described)
			}
			if called := structured("call", map[string]any{"name": "create_customer", "arguments": map[string]any{"tenant": "acme", "name": "Ada"}}); !reflect.DeepEqual(called,
				map[string]any{"tenant": "acme", "name": "Ada", "header": "acme"}) {
				t.Fatalf("call = %v, want the tool's own result with its x-mcp-header", called)
			}
			if result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge_refund"}); err != nil || result.IsError {
				t.Fatalf("a call of a tool by its own name = %+v, %v", result, err)
			}
			var wire *jsonrpc.Error
			if _, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "call", Arguments: map[string]any{"name": "missing"}}); !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInvalidParams {
				t.Fatalf("call of an unknown tool = %v", err)
			}
			if result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "describe", Arguments: map[string]any{"names": []string{"missing"}}}); err != nil || !result.IsError {
				t.Fatalf("describe of an unknown tool = %+v, %v", result, err)
			}
			if got := lists.Load(); got != test.lists {
				t.Fatalf("read the tools %d times, want %d", got, test.lists)
			}
		})
	}
}
