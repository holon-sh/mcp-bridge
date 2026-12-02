package proxy_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestParseRequest(t *testing.T) {
	version := `"io.modelcontextprotocol/protocolVersion":"2026-07-28"`
	info := `"io.modelcontextprotocol/clientInfo":{"name":"client","version":"1"}`
	capabilities := `"io.modelcontextprotocol/clientCapabilities":{}`
	meta := func(fields ...string) string { return `"_meta":{` + strings.Join(fields, ",") + `}` }
	named := func(field, value string) string {
		return `{"` + field + `":"` + value + `",` + meta(version, info, capabilities) + `}`
	}
	id, _ := jsonrpc.MakeID("1")
	for _, test := range []struct {
		name, method, params, want string
		headers                    http.Header
		header, notification       bool
		noParams                   bool
		code                       int64
	}{
		{name: "call", method: "tools/call", params: named("name", "echo"), headers: http.Header{"Mcp-Name": {"echo"}}, want: "echo"},
		{name: "resource", method: "resources/read", params: named("uri", "file:///a"), headers: http.Header{"Mcp-Name": {"file:///a"}}, want: "file:///a"},
		{name: "encoded name", method: "tools/call", params: named("name", "发布"), headers: http.Header{"Mcp-Name": {"=?base64?5Y+R5biD?="}}, want: "发布"},
		{name: "list without client info", params: `{` + meta(version, capabilities) + `}`},
		{name: "notification", notification: true, noParams: true, code: jsonrpc.CodeInvalidRequest},
		{name: "array params", params: `[]`, noParams: true, code: jsonrpc.CodeInvalidParams},
		{name: "missing version header", headers: http.Header{"Mcp-Protocol-Version": nil}, header: true, code: mcp.CodeHeaderMismatch},
		{name: "duplicate version header", headers: http.Header{"Mcp-Protocol-Version": {"2026-07-28", "2099-01-01"}}, header: true, code: mcp.CodeHeaderMismatch},
		{name: "unsupported version header", headers: http.Header{"Mcp-Protocol-Version": {"2099-01-01"}}, header: true, code: mcp.CodeUnsupportedProtocolVersion},
		{name: "metadata version", params: `{` + meta(`"io.modelcontextprotocol/protocolVersion":"2025-11-25"`, info, capabilities) + `}`, code: mcp.CodeHeaderMismatch},
		{name: "client name", params: `{` + meta(version, `"io.modelcontextprotocol/clientInfo":{"version":"1"}`, capabilities) + `}`, code: jsonrpc.CodeInvalidParams},
		{name: "malformed client info", params: `{` + meta(version, `"io.modelcontextprotocol/clientInfo":{"name":"client","version":"1","icons":1}`, capabilities) + `}`, code: jsonrpc.CodeInvalidParams},
		{name: "client version", params: `{` + meta(version, `"io.modelcontextprotocol/clientInfo":{"name":"client"}`, capabilities) + `}`, code: jsonrpc.CodeInvalidParams},
		{name: "client capabilities", params: `{` + meta(version, info) + `}`, code: jsonrpc.CodeInvalidParams},
		{name: "duplicate method", headers: http.Header{"Mcp-Method": {"tools/list", "tools/list"}}, header: true, code: mcp.CodeHeaderMismatch},
		{name: "other method", headers: http.Header{"Mcp-Method": {"prompts/list"}}, code: mcp.CodeHeaderMismatch},
		{name: "missing name", method: "tools/call", headers: http.Header{"Mcp-Name": {"echo"}}, code: jsonrpc.CodeInvalidParams},
		{name: "other name", method: "tools/call", params: named("name", "echo"), headers: http.Header{"Mcp-Name": {"other"}}, code: mcp.CodeHeaderMismatch},
		{name: "empty name", method: "tools/call", params: named("name", "echo"), headers: http.Header{"Mcp-Name": {""}}, header: true, code: mcp.CodeHeaderMismatch},
		{name: "unexpected name", headers: http.Header{"Mcp-Name": {"echo"}}, header: true, code: mcp.CodeHeaderMismatch},
		{name: "task poll", method: "tasks/get", params: named("taskId", "t1"), headers: http.Header{"Mcp-Name": {"t1"}}, want: "t1"},
		{name: "task update", method: "tasks/update", params: named("taskId", "t1"), headers: http.Header{"Mcp-Name": {"t1"}}, want: "t1"},
		{name: "task cancellation", method: "tasks/cancel", params: named("taskId", "t1"), headers: http.Header{"Mcp-Name": {"t1"}}, want: "t1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			method := cmp.Or(test.method, "tools/list")
			headers := http.Header{"Mcp-Protocol-Version": {proxy.CurrentVersion}, "Mcp-Method": {method}}
			maps.Copy(headers, test.headers)
			message := &jsonrpc.Request{ID: id, Method: method, Params: json.RawMessage(cmp.Or(test.params, `{`+meta(version, info, capabilities)+`}`))}
			if test.notification {
				message.ID = jsonrpc.ID{}
			}
			_, _, headerErr := proxy.ParseHeaders(headers, proxy.CurrentVersion)
			request, err := proxy.ParseRequest(headers, message, proxy.CurrentVersion)
			if (headerErr != nil) != test.header || cmp.Or(err, &jsonrpc.Error{}).Code != test.code {
				t.Fatalf("ParseHeaders = %v, ParseRequest = %v", headerErr, err)
			}
			if request.Message != message || request.Name != test.want || (request.Params == nil) != test.noParams {
				t.Fatalf("ParseRequest = %+v", request)
			}
		})
	}
}

func TestArgumentHeadersBoundPagination(t *testing.T) {
	pages := 0
	call := proxy.Request{Message: &jsonrpc.Request{Method: "tools/call"}, Name: "echo"}
	err := proxy.ValidateArgumentHeaders(t.Context(), http.Header{}, call, func(context.Context, string, json.RawMessage) (json.RawMessage, error) {
		pages++
		return json.Marshal(map[string]any{"tools": []any{}, "nextCursor": strings.Repeat("x", pages%101)})
	})
	if err == nil {
		t.Fatal("unbounded tool catalog pagination")
	}
}

func TestSetToolHeaders(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Region"}}}`)
	for _, test := range []struct {
		method, params string
		want           http.Header
	}{
		{"tools/call", `{"name":"echo","arguments":{"region":"eu"}}`, http.Header{"Mcp-Method": {"tools/call"}, "Mcp-Name": {"echo"}, "Mcp-Param-Region": {"eu"}}},
		{"tools/list", `{}`, http.Header{"Mcp-Method": {"tools/list"}}},
	} {
		t.Run(test.method, func(t *testing.T) {
			headers := http.Header{}
			err := proxy.SetToolHeaders(headers, &jsonrpc.Request{Method: test.method, Params: json.RawMessage(test.params)}, schema)
			if err != nil || !reflect.DeepEqual(headers, test.want) {
				t.Fatalf("headers = %v, %v; want %v", headers, err, test.want)
			}
		})
	}
}

func TestPages(t *testing.T) {
	const tool = `{"name":"echo","inputSchema":{"const":9007199254740993},"extension":{"retained":true}}`
	var wantTools []map[string]json.RawMessage
	_ = json.Unmarshal([]byte("["+tool+"]"), &wantTools)
	for _, stop := range []string{"complete", "early", "cancelled"} {
		t.Run(stop, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls, pages := 0, 0
			cancelled := false
			for tools, err := range proxy.Pages[map[string]json.RawMessage](ctx, "skills/list", "skills", json.RawMessage(`{"_meta":{"trace":"caller"},"extension":true}`), func(ctx context.Context, method string, raw json.RawMessage) (json.RawMessage, error) {
				var params map[string]json.RawMessage
				if ctx.Err() != nil || method != "skills/list" || json.Unmarshal(raw, &params) != nil ||
					string(params["_meta"]) != `{"trace":"caller"}` || string(params["extension"]) != "true" {
					t.Fatalf("request changed: %s %s", method, raw)
				}
				wantCursor := ""
				if calls > 0 {
					wantCursor = strconv.Quote(strconv.Itoa(calls))
				}
				if string(params["cursor"]) != wantCursor {
					t.Fatalf("cursor = %s, want %s", params["cursor"], wantCursor)
				}
				calls++
				cursor := ""
				if calls < 101 {
					cursor = strconv.Itoa(calls)
				}
				return fmt.Appendf(nil, `{"skills":[%s],"nextCursor":%q}`, tool, cursor), nil
			}) {
				if err != nil {
					if stop == "cancelled" && errors.Is(err, context.Canceled) {
						cancelled = true
						break
					}
					t.Fatal(err)
				}
				pages++
				if !reflect.DeepEqual(tools, wantTools) {
					t.Fatalf("tools changed: %v", tools)
				}
				if stop == "early" {
					break
				}
				if stop == "cancelled" {
					cancel()
				}
			}
			want := 101
			if stop != "complete" {
				want = 1
			}
			if stop == "cancelled" && !cancelled {
				t.Fatal("cancellation was not reported")
			}
			if calls != want || pages != want {
				t.Fatalf("requests/pages = %d/%d, want %d", calls, pages, want)
			}
		})
	}
}

func TestPageFailures(t *testing.T) {
	upstream := errors.New("unavailable")
	for _, test := range []struct {
		name string
		body string
		err  error
	}{
		{"missing tools", `{}`, nil},
		{"invalid cursor", `{"tools":[],"nextCursor":1}`, nil},
		{"cycle", `{"tools":[],"nextCursor":"again"}`, nil},
		{"upstream", "", upstream},
	} {
		t.Run(test.name, func(t *testing.T) {
			failed := false
			calls := 0
			for _, err := range proxy.Pages[map[string]json.RawMessage](t.Context(), "tools/list", "tools", json.RawMessage(`{}`), func(context.Context, string, json.RawMessage) (json.RawMessage, error) {
				calls++
				if calls > 2 {
					t.Fatal("pagination did not stop")
				}
				return json.RawMessage(test.body), test.err
			}) {
				if err != nil {
					failed = true
					if test.err != nil && !errors.Is(err, test.err) {
						t.Fatalf("upstream error lost: %v", err)
					}
				}
			}
			if !failed {
				t.Fatal("invalid catalog accepted")
			}
		})
	}
}

func TestHeaderEncoding(t *testing.T) {
	headers := func(names ...string) http.Header {
		return http.Header{"Mcp-Protocol-Version": {proxy.CurrentVersion}, "Mcp-Method": {"tools/call"}, "Mcp-Name": names}
	}
	for _, test := range []struct{ value, wire string }{
		{"echo", "echo"},
		{"发布", "=?base64?5Y+R5biD?="},
		{" spaced ", "=?base64?IHNwYWNlZCA=?="},
		{"=?base64?literal?=", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="},
	} {
		if got := proxy.EncodeHeader(test.value); got != test.wire {
			t.Errorf("encode %q = %q, want %q", test.value, got, test.wire)
		}
		if _, got, err := proxy.ParseHeaders(headers(test.wire), proxy.CurrentVersion); err != nil || got != test.value {
			t.Errorf("decode %q = %q, %v", test.wire, got, err)
		}
	}
	for _, values := range [][]string{nil, {"a", "b"}, {" unencoded "}, {"发布"}, {"=?base64?Zg=="}, {"=?base64?Zh==?="}, {"=?base64?/w==?="}, {"=?base64?Zg==\n?="}} {
		if _, _, err := proxy.ParseHeaders(headers(values...), proxy.CurrentVersion); err == nil || err.Code != mcp.CodeHeaderMismatch {
			t.Errorf("invalid header accepted: %q", values)
		}
	}
}

// catalog is an upstream server with a tools/list of one tool a page. It
// counts its listings and calls changed when it serves the last page of one.
type catalog struct {
	tools   []map[string]any
	hints   map[string]any
	lists   int
	changed func()
}

func (c *catalog) request(_ context.Context, _ string, params json.RawMessage) (json.RawMessage, error) {
	var request struct {
		Cursor string `json:"cursor"`
	}
	_ = json.Unmarshal(params, &request)
	page, _ := strconv.Atoi(request.Cursor)
	if page == 0 {
		c.lists++
	}
	result := map[string]any{"tools": c.tools[page : page+1]}
	maps.Copy(result, c.hints)
	if page+1 < len(c.tools) {
		result["nextCursor"] = strconv.Itoa(page + 1)
	} else if c.changed != nil {
		c.changed()
	}
	return json.Marshal(result)
}

// regionTool is a tool whose options.region argument is carried in header, if any.
func regionTool(name, header string) map[string]any {
	region := map[string]any{"type": "string"}
	if header != "" {
		region["x-mcp-header"] = header
	}
	return map[string]any{"name": name, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"options": map[string]any{"type": "object", "properties": map[string]any{"region": region}}}}}
}

func TestToolHeaders(t *testing.T) {
	eu, us := http.Header{"Mcp-Param-Region": {"eu"}}, http.Header{"Mcp-Param-Region": {"us"}}
	setup := func(t *testing.T, subscribed bool, hints map[string]any) (*proxy.ToolHeaders, *catalog, func(tool string, headers http.Header) bool) {
		tools := &proxy.ToolHeaders{}
		tools.SetSubscribed(subscribed)
		upstream := &catalog{tools: []map[string]any{regionTool("echo", ""), regionTool("region", "Region")}, hints: hints}
		// accepted validates a call of tool with region eu, and reports
		// whether it was accepted rather than rejected for its headers.
		accepted := func(tool string, headers http.Header) bool {
			t.Helper()
			call := proxy.Request{Message: &jsonrpc.Request{Method: "tools/call"}, Name: tool, Params: map[string]json.RawMessage{"arguments": json.RawMessage(`{"options":{"region":"eu"}}`)}}
			err := tools.Validate(t.Context(), headers, call, upstream.request)
			var wire *jsonrpc.Error
			if err != nil && (!errors.As(err, &wire) || wire.Code != mcp.CodeHeaderMismatch) {
				t.Fatalf("%s with %v: %v", tool, headers, err)
			}
			return err == nil
		}
		return tools, upstream, accepted
	}
	t.Run("kept while subscribed", func(t *testing.T) {
		tools, upstream, accepted := setup(t, true, nil)
		for range 3 {
			if !accepted("region", eu) || !accepted("echo", nil) {
				t.Fatal("matching headers rejected")
			}
		}
		if upstream.lists != 1 {
			t.Fatalf("%d listings, want 1", upstream.lists)
		}
		if accepted("region", us) || accepted("region", nil) {
			t.Fatal("a header that does not match its argument was accepted")
		}
		tools.Changed()
		upstream.lists = 0
		accepted("region", eu)
		accepted("region", eu)
		if upstream.lists != 1 {
			t.Fatalf("%d listings after a change, want 1", upstream.lists)
		}
		tools.SetSubscribed(false)
		accepted("region", eu)
		accepted("region", eu)
		if upstream.lists != 3 {
			t.Fatalf("%d listings unsubscribed, want 3", upstream.lists)
		}
	})
	t.Run("out of date", func(t *testing.T) {
		_, upstream, accepted := setup(t, true, nil)
		accepted("region", eu)
		// The server changes its tools without notifying.
		upstream.tools = []map[string]any{regionTool("echo", "Region"), regionTool("region", ""), regionTool("zone", "Zone")}
		if accepted("echo", us) {
			t.Fatal("a header that does not match its argument was accepted")
		}
		if !accepted("region", nil) {
			t.Fatal("a call without a header the tool no longer declares was rejected")
		}
		if accepted("zone", nil) || !accepted("zone", http.Header{"Mcp-Param-Zone": {"eu"}}) {
			t.Fatal("a new tool's header was not checked")
		}
	})
	t.Run("changed while listing", func(t *testing.T) {
		tools, upstream, accepted := setup(t, true, nil)
		upstream.changed = tools.Changed
		accepted("region", eu)
		upstream.changed = nil
		accepted("region", eu)
		accepted("region", eu)
		if upstream.lists != 2 {
			t.Fatalf("%d listings, want 2", upstream.lists)
		}
	})
	for _, test := range []struct {
		name       string
		subscribed bool
		hints      map[string]any
		lists      int
	}{
		{"unsubscribed", false, nil, 3},
		{"unsubscribed with ttl", false, map[string]any{"ttlMs": 60000, "cacheScope": "public"}, 1},
		{"private", true, map[string]any{"ttlMs": 60000, "cacheScope": "private"}, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, upstream, accepted := setup(t, test.subscribed, test.hints)
			for range 3 {
				if !accepted("region", eu) {
					t.Fatal("matching header rejected")
				}
			}
			if upstream.lists != test.lists {
				t.Fatalf("%d listings, want %d", upstream.lists, test.lists)
			}
		})
	}
}

func TestToolHeadersSetHeaders(t *testing.T) {
	tools := &proxy.ToolHeaders{}
	tools.SetSubscribed(true)
	upstream := &catalog{tools: []map[string]any{regionTool("echo", ""), regionTool("region", "Region")}}
	set := func(method, name string, want http.Header, lists int, kept bool) {
		t.Helper()
		params, _ := json.Marshal(map[string]any{"name": name, "arguments": map[string]any{"options": map[string]any{"region": "eu"}}})
		headers := http.Header{}
		got, err := tools.SetHeaders(t.Context(), headers, &jsonrpc.Request{Method: method, Params: params}, upstream.request)
		want = want.Clone()
		if want == nil {
			want = http.Header{}
		}
		want.Set("Mcp-Method", method)
		want.Set("Mcp-Name", name)
		if err != nil || got != kept || upstream.lists != lists || !reflect.DeepEqual(headers, want) {
			t.Fatalf("%s %s: kept %t, %v after %d listings, error %v; want kept %t, %v after %d", method, name, got, headers, upstream.lists, err, kept, want, lists)
		}
	}
	set("tools/call", "region", http.Header{"Mcp-Param-Region": {"eu"}}, 1, false)
	set("tools/call", "region", http.Header{"Mcp-Param-Region": {"eu"}}, 1, true)
	set("tools/call", "echo", nil, 1, true)
	set("prompts/get", "region", nil, 1, false)
	// Until the server's change reaches Changed, the kept listing sets the old header.
	upstream.tools[1] = regionTool("region", "Zone")
	set("tools/call", "region", http.Header{"Mcp-Param-Region": {"eu"}}, 1, true)
	tools.Changed()
	set("tools/call", "region", http.Header{"Mcp-Param-Zone": {"eu"}}, 2, false)
	set("tools/call", "unlisted", nil, 3, false)
}
