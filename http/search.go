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
// calls of search and describe itself, sends a call of call to next as a call
// of the tool it names, and passes every other request to next, a handler for
// the current version, including a call of one of next's own tools.
//
// It reads next's tools with each request's headers and _meta, and keeps them
// for as long as every page of next's tools/list is public and has a ttlMs.
// A call body larger than maxMessageBytes is rejected. Wrap the result with
// [WithLegacyClients] to serve 2025 clients too.
func WithSearch(next http.Handler, maxMessageBytes int64) http.Handler {
	s := &search{next: next}
	own := mcp.NewStreamableHTTPHandler(s.server, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, name, issue := proxy.ParseHeaders(r.Header, proxy.CurrentVersion)
		switch {
		case issue != nil:
			next.ServeHTTP(w, r)
		case method == proxy.MethodCallTool && name == callTool.Name:
			s.call(w, r, maxMessageBytes)
		case method == proxy.MethodListTools, method == proxy.MethodCallTool && (name == searchTool.Name || name == describeTool.Name):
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

type search struct {
	next   http.Handler
	cached atomic.Pointer[catalog]
}

// catalog is next's tools, and until when they may be used without reading them again.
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

// server answers r's tools/list, search or describe, reading next's tools with r's headers.
func (s *search) server(r *http.Request) *mcp.Server {
	server := mcp.NewServer(translate.Bridge, &mcp.ServerOptions{SupportedProtocolVersions: []string{proxy.CurrentVersion}})
	mcp.AddTool(server, &searchTool, func(ctx context.Context, request *mcp.CallToolRequest, input searchInput) (*mcp.CallToolResult, searchOutput, error) {
		tools, err := s.list(r, request.Params.Meta)
		return nil, searchOutput{best(tools, input.Query)}, err
	})
	// The output is untyped so that the definitions pass through as next listed them.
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
	server.AddTool(&callTool, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return nil, errors.New("call is sent to the tool it names")
	})
	return server
}

// call sends r, a call of call, to next as a call of the tool it names, with that tool's headers.
func (s *search) call(w http.ResponseWriter, r *http.Request, maxMessageBytes int64) {
	message := ReadMessage(w, r, maxMessageBytes)
	if message == nil {
		return
	}
	request, issue := proxy.ParseRequest(r.Header, message, proxy.CurrentVersion)
	var id jsonrpc.ID
	if request.Message != nil {
		id = request.Message.ID
	}
	var target struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	var tool listedTool
	if issue == nil {
		_ = json.Unmarshal(request.Params["arguments"], &target)
		tools, err := s.list(r, request.Params["_meta"])
		if err == nil {
			tool, err = named(tools, target.Name)
		}
		if err != nil {
			issue = &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: err.Error()}
		}
	}
	if issue != nil {
		WriteError(w, cmp.Or(proxy.ErrorStatus(issue.Code), http.StatusBadRequest), id, issue)
		return
	}
	request.Params["name"], _ = json.Marshal(tool.Name)
	request.Params["arguments"] = target.Arguments
	if target.Arguments == nil {
		request.Params["arguments"] = json.RawMessage(`{}`)
	}
	forwarded := &jsonrpc.Request{ID: id, Method: proxy.MethodCallTool}
	forwarded.Params, _ = json.Marshal(request.Params)
	r = currentRequest(r.Context(), r, forwarded)
	if err := proxy.SetToolHeaders(r.Header, forwarded, tool.InputSchema); err != nil {
		writeHeaderError(w, id, err)
		return
	}
	s.next.ServeHTTP(w, r)
}

// list is next's tools, read with r's headers and meta unless the last ones read are still fresh.
func (s *search) list(r *http.Request, meta any) ([]listedTool, error) {
	if cached := s.cached.Load(); cached != nil && time.Now().Before(cached.until) {
		return cached.tools, nil
	}
	params, _ := json.Marshal(map[string]any{"_meta": meta})
	id, _ := jsonrpc.MakeID(float64(0))
	ttl, public := time.Duration(1<<63-1), true
	var tools []listedTool
	for page, err := range proxy.Pages[json.RawMessage](r.Context(), proxy.MethodListTools, "tools", params, func(ctx context.Context, method string, params json.RawMessage) (json.RawMessage, error) {
		response := httptest.NewRecorder()
		s.next.ServeHTTP(response, currentRequest(ctx, r, &jsonrpc.Request{ID: id, Method: method, Params: params}))
		reply := recordedReply(response)
		switch {
		case reply == nil:
			return nil, errors.New("the server answered tools/list with HTTP " + http.StatusText(response.Code))
		case reply.Error != nil:
			return nil, reply.Error
		}
		var cacheable mcp.Cacheable
		_ = json.Unmarshal(reply.Result, &cacheable)
		ttl, public = min(ttl, time.Duration(cacheable.TTLMs)*time.Millisecond), public && cacheable.CacheScope != "private"
		return reply.Result, nil
	}) {
		if err != nil {
			return nil, err
		}
		for _, definition := range page {
			tool := listedTool{definition: definition}
			if err := json.Unmarshal(definition, &tool); err != nil {
				return nil, err
			}
			tools = append(tools, tool)
		}
	}
	if public {
		s.cached.Store(&catalog{tools, time.Now().Add(ttl)})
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

// best is the tools whose name, title or description contains every word of query: those whose name and title hold
// more of the words first, and then those whose name and title are shorter, which are the more specific.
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
