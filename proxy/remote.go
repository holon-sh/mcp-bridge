package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/holon-sh/mcp-bridge/internal/translate"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// NewRemoteTransport wraps base so current requests, which callers have checked
// with [ParseRequest], can use legacy Streamable HTTP servers. A legacy
// server's result gets the fields of a current result, and a tools/list,
// tools/call or server/discover request whose answer identifies a legacy
// server is retried in a legacy session.
//
// Answers of any size pass on as they arrive, and the transport keeps at most
// maxMessageBytes of one: the start of an answer that can identify a legacy
// server, and what a legacy server answers to initialize, which fails if it is
// larger.
func NewRemoteTransport(base http.RoundTripper, maxMessageBytes int64) http.RoundTripper {
	return legacyFallback{base: cmp.Or(base, http.DefaultTransport), maxMessageBytes: maxMessageBytes}
}

type legacyFallback struct {
	base            http.RoundTripper
	maxMessageBytes int64
}

func (t legacyFallback) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body == nil {
		return t.base.RoundTrip(r)
	}
	sent, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.Header.Del("Accept-Encoding")
	r.Body = io.NopCloser(bytes.NewReader(sent))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(sent)), nil }
	response, err := t.base.RoundTrip(r)
	if err != nil {
		return response, err
	}
	media, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	method := r.Header.Get(HeaderMethod)
	stream := method == MethodDiscover && response.StatusCode == http.StatusOK && media == "text/event-stream"
	switch response.StatusCode {
	case http.StatusOK:
		if !stream && media != "application/json" {
			return response, nil
		}
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		if method != MethodDiscover {
			return response, nil
		}
	case http.StatusBadRequest:
	default:
		return response, nil
	}
	originalBody := response.Body
	var read bytes.Buffer
	code, err := translate.ErrorCode(io.TeeReader(io.LimitReader(originalBody, t.maxMessageBytes+1), &read), media == "text/event-stream", int(t.maxMessageBytes))
	if err != nil {
		_ = originalBody.Close()
		return nil, err
	}
	if slices.Contains([]string{MethodDiscover, MethodListTools, MethodCallTool}, method) && legacyAnswer(method, response.StatusCode, code) {
		message, _ := jsonrpc.DecodeMessage(sent)
		if request, ok := message.(*jsonrpc.Request); ok {
			_ = originalBody.Close()
			return t.legacy(r, request)
		}
	}
	response.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(&read, originalBody), originalBody}
	if response.StatusCode == http.StatusOK && !stream {
		response.Body, response.ContentLength = translate.ForCurrentClient(response.Body, int(t.maxMessageBytes)), -1
		response.Header.Del("Content-Length")
	}
	return response, nil
}

// legacyAnswer reports whether a server's answer to a current request of
// method, with status and an error's code or 0, identifies a legacy server
// under [MCP backward compatibility]: a 400 without an error a current server
// answers with 400, an [UnsupportedProtocolVersionError], whose versions are
// legacy ones to the bridge, or an unknown [server/discover], which every
// current server implements.
//
// [MCP backward compatibility]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#backward-compatibility
// [UnsupportedProtocolVersionError]: https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#protocol-version-negotiation
// [server/discover]: https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#protocol-version-negotiation
func legacyAnswer(method string, status int, code int64) bool {
	return status == http.StatusBadRequest && ErrorStatus(code) != http.StatusBadRequest ||
		code == mcp.CodeUnsupportedProtocolVersion || method == MethodDiscover && code == jsonrpc.CodeMethodNotFound
}

// legacy sends request to a legacy server in a session of its own, which ends
// when the response's body is closed. It relays the result without decoding it.
func (t legacyFallback) legacy(r *http.Request, request *jsonrpc.Request) (*http.Response, error) {
	var params struct {
		Meta      map[string]json.RawMessage `json:"_meta,omitempty"`
		Name      json.RawMessage            `json:"name,omitempty"`
		Arguments json.RawMessage            `json:"arguments,omitempty"`
		Cursor    json.RawMessage            `json:"cursor,omitempty"`
	}
	if request.Method == MethodCallTool {
		params.Arguments = json.RawMessage(`{}`)
	}
	_ = json.Unmarshal(request.Params, &params)
	info := params.Meta[mcp.MetaKeyClientInfo]
	if info == nil {
		info, _ = json.Marshal(translate.Bridge)
	}
	for _, key := range []string{mcp.MetaKeyProtocolVersion, mcp.MetaKeyClientInfo, mcp.MetaKeyClientCapabilities, "progressToken"} {
		delete(params.Meta, key)
	}
	request.Params, _ = json.Marshal(params)
	s := &legacySession{legacyFallback: t, request: r, headers: r.Header.Clone()}
	maps.DeleteFunc(s.headers, func(key string, _ []string) bool {
		lower := strings.ToLower(key)
		return strings.HasPrefix(lower, "mcp-") || slices.Contains([]string{"last-event-id", "content-length"}, lower)
	})
	s.headers.Set("Content-Type", "application/json")
	s.headers.Set("Accept", "application/json, text/event-stream")
	versions := mcp.SupportedProtocolVersions()
	hello, _ := json.Marshal(map[string]any{
		"protocolVersion": versions[slices.IndexFunc(versions, IsLegacyVersion)], "capabilities": struct{}{}, "clientInfo": info,
	})
	id, _ := jsonrpc.MakeID("initialize")
	response, err := s.ask(&jsonrpc.Request{ID: id, Method: "initialize", Params: hello})
	if err == nil && response.StatusCode == http.StatusOK {
		response, err = s.initialized(response, request)
	}
	if err != nil || response.StatusCode != http.StatusOK {
		s.end()
		return response, err
	}
	response.Body = sessionBody{response.Body, s}
	return response, nil
}

// legacySession is a session with a legacy server for one request.
type legacySession struct {
	legacyFallback
	request *http.Request
	headers http.Header
}

const headerSession = "Mcp-Session-Id"

type sessionBody struct {
	io.ReadCloser
	session *legacySession
}

func (b sessionBody) Close() error {
	defer b.session.end()
	return b.ReadCloser.Close()
}

func (s *legacySession) send(ctx context.Context, method string, message jsonrpc.Message) (*http.Response, error) {
	var data []byte
	if message != nil {
		data, _ = jsonrpc.EncodeMessage(message)
	}
	r, err := http.NewRequestWithContext(ctx, method, s.request.URL.String(), bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	r.Header = s.headers.Clone()
	return s.base.RoundTrip(r)
}

// tell sends a message that has no response, even after the request's context
// ended.
func (s *legacySession) tell(method string, message jsonrpc.Message) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.request.Context()), 5*time.Second)
	defer cancel()
	if answer, err := s.send(ctx, method, message); err == nil {
		_ = answer.Body.Close()
	}
}

func (s *legacySession) end() {
	if s.headers.Get(headerSession) != "" {
		s.tell(http.MethodDelete, nil)
	}
}

func (s *legacySession) refused(answer *http.Response) *http.Response {
	answer.Header.Del("Set-Cookie")
	answer.Header.Del(headerSession)
	answer.Request = s.request
	return answer
}

func (s *legacySession) respond(body io.ReadCloser) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}, "Cache-Control": {"no-store"}},
		Body: body, ContentLength: -1, Request: s.request,
	}
}

// ask sends request and returns the server's response once it begins, or the
// server's refusal with an HTTP status.
func (s *legacySession) ask(request *jsonrpc.Request) (*http.Response, error) {
	ctx := s.request.Context()
	failed := func(err error) (*http.Response, error) {
		if ctx.Err() == nil {
			return nil, fmt.Errorf("%s in a legacy MCP session: %w", request.Method, err)
		}
		if request.Method != "initialize" {
			params, _ := json.Marshal(&mcp.CancelledParams{RequestID: request.ID.Raw()})
			s.tell(http.MethodPost, &jsonrpc.Request{Method: "notifications/cancelled", Params: params})
		}
		return nil, ctx.Err()
	}
	answer, err := s.send(ctx, http.MethodPost, request)
	if err != nil {
		return failed(err)
	}
	if answer.StatusCode >= 400 {
		return s.refused(answer), nil
	}
	if id := answer.Header.Get(headerSession); id != "" {
		s.headers.Set(headerSession, id)
	}
	id, _ := json.Marshal(request.ID.Raw())
	media, _, _ := mime.ParseMediaType(answer.Header.Get("Content-Type"))
	body := translate.FromLegacyServer(answer.Body, media == "text/event-stream", int(s.maxMessageBytes), id, func(raw json.RawMessage, method string) {
		// A server can only ping a client that declares no capabilities.
		reply := &jsonrpc.Response{Result: json.RawMessage(`{}`)}
		if method != "ping" {
			reply = &jsonrpc.Response{Error: &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "unsupported method: " + method}}
		}
		var id any
		_ = json.Unmarshal(raw, &id)
		reply.ID, _ = jsonrpc.MakeID(id)
		s.tell(http.MethodPost, reply)
	})
	response := bufio.NewReader(body)
	if _, err := response.Peek(1); err != nil {
		_ = body.Close()
		return failed(fmt.Errorf("no response with HTTP %d: %w", answer.StatusCode, err))
	}
	return s.respond(struct {
		io.Reader
		io.Closer
	}{response, body}), nil
}

// initialized completes the handshake with the server's response to initialize,
// and then returns what the server answers request.
func (s *legacySession) initialized(response *http.Response, request *jsonrpc.Request) (*http.Response, error) {
	data, err := io.ReadAll(io.LimitReader(response.Body, s.maxMessageBytes+1))
	_ = response.Body.Close()
	if err != nil {
		return nil, err
	}
	var reply struct {
		Error  *jsonrpc.Error `json:"error"`
		Result struct {
			ProtocolVersion string                       `json:"protocolVersion"`
			Capabilities    translate.ServerCapabilities `json:"capabilities"`
			ServerInfo      json.RawMessage              `json:"serverInfo"`
			Instructions    string                       `json:"instructions"`
		} `json:"result"`
	}
	if err := json.Unmarshal(data, &reply); err != nil {
		return nil, fmt.Errorf("read the legacy MCP server's initialize response: %w", err)
	}
	if reply.Error != nil {
		return nil, reply.Error
	}
	server := reply.Result
	if !IsLegacyVersion(server.ProtocolVersion) {
		return nil, UnsupportedVersion(server.ProtocolVersion, mcp.SupportedProtocolVersions())
	}
	s.headers.Set(HeaderProtocolVersion, server.ProtocolVersion)
	answer, err := s.send(s.request.Context(), http.MethodPost, &jsonrpc.Request{Method: "notifications/initialized"})
	if err != nil {
		return nil, err
	}
	if answer.StatusCode >= 400 {
		return s.refused(answer), nil
	}
	_ = answer.Body.Close()
	if request.Method != MethodDiscover {
		return s.ask(request)
	}
	result, _ := json.Marshal(&mcp.DiscoverResult{
		SupportedVersions: []string{CurrentVersion},
		Capabilities:      &mcp.ServerCapabilities{Tools: server.Capabilities.Kept().Tools},
		Instructions:      server.Instructions,
		Meta:              mcp.Meta{mcp.MetaKeyServerInfo: server.ServerInfo},
	})
	body, _ := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: request.ID, Result: translate.Result(result)})
	return s.respond(io.NopCloser(bytes.NewReader(body))), nil
}
