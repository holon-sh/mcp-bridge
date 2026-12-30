package mcphttp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/holon-sh/mcp-bridge/internal/translate"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// WithSearch serves next's tools as three, search, describe and call, for a
// server with more tools than a client should list. It answers tools/list and
// calls of those three itself: call calls the tool it names on next, as a
// client calling it directly would. Every other request reaches next, a handler
// for the current version, including a call of one of next's own tools.
//
// It reads next's tools with each request's headers and _meta, and keeps them
// for as long as every page of next's tools/list is public and has a ttlMs.
// A request body, or a page of next's tools, larger than maxMessageBytes is
// rejected. Wrap the result with [WithLegacyClients] to serve 2025 clients too.
func WithSearch(next http.Handler, maxMessageBytes int64) http.Handler {
	s := &search{next: next, maxMessageBytes: maxMessageBytes}
	own := mcp.NewStreamableHTTPHandler(s.server, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, MaxRequestBodyBytes: maxMessageBytes})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch method, name, _ := proxy.ParseHeaders(r.Header, proxy.CurrentVersion); {
		case method == proxy.MethodCallTool && name == callTool.Name:
			s.call(w, r)
		case method == proxy.MethodListTools, method == proxy.MethodCallTool && slices.Contains([]string{searchTool.Name, describeTool.Name}, name):
			own.ServeHTTP(w, r)
		default:
			next.ServeHTTP(w, r)
		}
	})
}

var (
	searchTool = mcp.Tool{
		Name:        "search",
		Description: "Find this server's tools whose name, title or description contains every word of the query. Returns the 20 best matches, best first.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
	describeTool = mcp.Tool{
		Name:        "describe",
		Description: "Read the complete definitions, including input schemas, of tools that search found.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
	callTool = mcp.Tool{
		Name:        "call",
		Description: "Call a tool that search found, with arguments that match its input schema.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"},"arguments":{"type":"object"}},"required":["name"]}`),
	}
)

const searchMatches = 20

var (
	schemas = mcp.NewSchemaCache()
	id, _   = jsonrpc.MakeID(float64(0))
)

type search struct {
	next            http.Handler
	maxMessageBytes int64
	cached          atomic.Pointer[catalog]
}

type catalog struct {
	tools []listedTool
	until time.Time
}

type listedTool struct {
	match
	InputSchema json.RawMessage `json:"inputSchema"`
	definition  json.RawMessage
}

type match struct {
	Name        string `json:"name"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
}

type searchInput struct {
	Query string `json:"query" jsonschema:"words that a tool's name, title or description must all contain"`
}

type searchOutput struct {
	Tools []match `json:"tools"`
}

type describeInput struct {
	Names []string `json:"names" jsonschema:"tool names that search returned"`
}

type callInput struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

func (s *search) server(r *http.Request) *mcp.Server {
	server := mcp.NewServer(translate.Bridge, &mcp.ServerOptions{SupportedProtocolVersions: []string{proxy.CurrentVersion}, SchemaCache: schemas})
	mcp.AddTool(server, &searchTool, func(ctx context.Context, request *mcp.CallToolRequest, input searchInput) (*mcp.CallToolResult, searchOutput, error) {
		tools, err := s.list(r, request.Params.Meta)
		return nil, searchOutput{best(tools, input.Query)}, err
	})
	mcp.AddTool(server, &describeTool, func(ctx context.Context, request *mcp.CallToolRequest, input describeInput) (*mcp.CallToolResult, any, error) {
		tools, err := s.list(r, request.Params.Meta)
		if err != nil {
			return nil, nil, err
		}
		definitions := make([]json.RawMessage, len(input.Names))
		for i, name := range input.Names {
			tool, err := named(tools, name)
			if err != nil {
				return nil, nil, err
			}
			definitions[i] = tool.definition
		}
		return nil, map[string]any{"tools": definitions}, nil
	})
	server.AddTool(&callTool, nil)
	return server
}

// call sends next the call that a call of [callTool] is for, and next answers it.
func (s *search) call(w http.ResponseWriter, r *http.Request) {
	message := ReadMessage(w, r, s.maxMessageBytes)
	if message == nil {
		return
	}
	request, issue := proxy.ParseRequest(r.Header, message, proxy.CurrentVersion)
	if issue != nil {
		WriteError(w, 400, cmp.Or(request.Message, &jsonrpc.Request{}).ID, issue)
		return
	}
	call, err := s.named(r, request)
	if err == nil {
		s.next.ServeHTTP(w, call)
		return
	}
	reply := &jsonrpc.Response{ID: request.Message.ID}
	if wire, ok := errors.AsType[*jsonrpc.Error](err); ok {
		reply.Error = wire
	} else {
		result, _ := json.Marshal(&mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}, IsError: true})
		reply.Result = translate.Result(result)
	}
	data, _ := jsonrpc.EncodeMessage(reply)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (s *search) named(r *http.Request, request proxy.Request) (*http.Request, error) {
	var input callInput
	_ = json.Unmarshal(request.Params["arguments"], &input)
	tools, err := s.list(r, request.Meta)
	if err != nil {
		return nil, err
	}
	tool, err := named(tools, input.Name)
	if err != nil {
		return nil, err
	}
	request.Params["name"], _ = json.Marshal(tool.Name)
	request.Params["arguments"], _ = json.Marshal(input.Arguments)
	request.Message.Params, _ = json.Marshal(request.Params)
	call := currentRequest(r, request.Message)
	return call, proxy.SetToolHeaders(call.Header, request.Message, tool.InputSchema)
}

func (s *search) send(request *http.Request) (json.RawMessage, error) {
	response := &recorder{httptest.NewRecorder(), s.maxMessageBytes}
	s.next.ServeHTTP(response, request)
	reply := recordedReply(response.ResponseRecorder)
	switch {
	case response.left < 0:
		return nil, translate.ErrTooLarge
	case reply == nil:
		return nil, errors.New(request.Header.Get(proxy.HeaderMethod) + " answered HTTP " + http.StatusText(response.Code))
	case reply.Error != nil:
		return nil, reply.Error
	}
	return reply.Result, nil
}

func (s *search) list(r *http.Request, meta any) ([]listedTool, error) {
	if cached := s.cached.Load(); cached != nil && time.Now().Before(cached.until) {
		return cached.tools, nil
	}
	params, _ := json.Marshal(map[string]any{"_meta": meta})
	definitions, hints, err := proxy.ListTools(r.Context(), params, func(ctx context.Context, method string, params json.RawMessage) (json.RawMessage, error) {
		return s.send(currentRequest(r.WithContext(ctx), &jsonrpc.Request{ID: id, Method: method, Params: params}))
	})
	if err != nil {
		return nil, err
	}
	tools := make([]listedTool, len(definitions))
	for i, definition := range definitions {
		tools[i].definition = definition
		if err := json.Unmarshal(definition, &tools[i]); err != nil {
			return nil, err
		}
	}
	if hints.CacheScope != "private" {
		s.cached.Store(&catalog{tools, time.Now().Add(time.Duration(hints.TTLMs) * time.Millisecond)})
	}
	return tools, nil
}

func named(tools []listedTool, name string) (listedTool, error) {
	i := slices.IndexFunc(tools, func(tool listedTool) bool { return tool.Name == name })
	if i < 0 {
		return listedTool{}, errors.New("unknown tool " + name)
	}
	return tools[i], nil
}

func best(tools []listedTool, query string) []match {
	type scored struct {
		match
		score, length int
	}
	var found []scored
	words := strings.Fields(strings.ToLower(query))
tools:
	for _, tool := range tools {
		heading, text := strings.ToLower(tool.Name+" "+tool.Title), strings.ToLower(tool.Description)
		candidate := scored{match: tool.match, length: len(heading)}
		for _, word := range words {
			switch {
			case strings.Contains(heading, word):
				candidate.score++
			case !strings.Contains(text, word):
				continue tools
			}
		}
		found = append(found, candidate)
	}
	slices.SortStableFunc(found, func(a, b scored) int { return cmp.Or(b.score-a.score, a.length-b.length) })
	matches := []match{}
	for _, f := range found[:min(len(found), searchMatches)] {
		matches = append(matches, f.match)
	}
	return matches
}
