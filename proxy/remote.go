package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/holon-sh/mcp-bridge/internal/remote"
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
// The transport keeps at most maxMessageBytes of an answer, and decodes only
// what it translates. A larger answer to a current request passes on as it is,
// and one in a legacy session fails.
func NewRemoteTransport(base http.RoundTripper, maxMessageBytes int64) http.RoundTripper {
	return legacyFallback{cmp.Or(base, http.DefaultTransport), int(maxMessageBytes)}
}

type legacyFallback struct {
	base            http.RoundTripper
	maxMessageBytes int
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
	answer := io.LimitReader(originalBody, int64(t.maxMessageBytes)+1)
	var reply *jsonrpc.Response
	if stream {
		reply = remote.Reply(response.Header, io.TeeReader(answer, &read), t.maxMessageBytes+1)
	} else if _, err := read.ReadFrom(answer); err != nil {
		_ = originalBody.Close()
		return nil, err
	} else {
		message, _ := remote.DecodeMessage(read.Bytes())
		reply, _ = message.(*jsonrpc.Response)
	}
	response.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(read.Bytes()), originalBody), originalBody}
	if slices.Contains([]string{MethodDiscover, MethodListTools, MethodCallTool}, method) && legacyAnswer(method, response.StatusCode, reply) {
		message, _ := jsonrpc.DecodeMessage(sent)
		if request, issue := ParseRequest(r.Header, message, CurrentVersion); issue == nil {
			_ = originalBody.Close()
			return t.legacy(r, request)
		}
	}
	if reply == nil || stream {
		return response, nil
	}
	if result := translate.Result(reply.Result); !bytes.Equal(result, reply.Result) {
		reply.Result = result
		body, _ := jsonrpc.EncodeMessage(reply)
		_ = originalBody.Close()
		response.Body, response.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
		response.Header.Del("Content-Length")
	}
	return response, nil
}

// legacyAnswer reports whether a server's answer to a current request of
// method, with status and reply, identifies a legacy server under [MCP backward
// compatibility]: a 400 without an error a current server answers with 400, an
// [UnsupportedProtocolVersionError], whose versions are legacy ones to the
// bridge, or an unknown [server/discover], which every current server
// implements.
//
// [MCP backward compatibility]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#backward-compatibility
// [UnsupportedProtocolVersionError]: https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#protocol-version-negotiation
// [server/discover]: https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#protocol-version-negotiation
func legacyAnswer(method string, status int, reply *jsonrpc.Response) bool {
	var code int64
	if wire := (*jsonrpc.Error)(nil); reply != nil && errors.As(reply.Error, &wire) {
		code = wire.Code
	}
	return status == http.StatusBadRequest && ErrorStatus(code) != http.StatusBadRequest ||
		code == mcp.CodeUnsupportedProtocolVersion || method == MethodDiscover && code == jsonrpc.CodeMethodNotFound
}

// legacy answers request with what a legacy server answers it in a session of
// its own.
func (t legacyFallback) legacy(r *http.Request, request Request) (*http.Response, error) {
	s := legacySession{t, (&http.Request{URL: r.URL, Header: r.Header.Clone()}).WithContext(r.Context())}
	maps.DeleteFunc(s.Header, func(key string, _ []string) bool {
		lower := strings.ToLower(key)
		return strings.HasPrefix(lower, "mcp-") || slices.Contains([]string{"last-event-id", "content-length"}, lower)
	})
	s.Header.Set("Content-Type", "application/json")
	s.Header.Set("Accept", "application/json, text/event-stream")
	reply, err := s.relay(request)
	if ended := r.Context().Err(); ended != nil {
		go s.end(request.Message.ID)
		return nil, ended
	}
	s.end(request.Message.ID)
	if refused, ok := errors.AsType[refusal](err); ok {
		refused.Header.Del("Set-Cookie")
		refused.Header.Del(headerSession)
		refused.Request = r
		return refused.Response, nil
	}
	if err != nil {
		return nil, err
	}
	body, _ := jsonrpc.EncodeMessage(reply)
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}, "Cache-Control": {"no-store"}},
		Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: r,
	}, nil
}

const headerSession = "Mcp-Session-Id"

// legacySession is a session with a legacy server for one request. Its messages
// have the URL, context and headers of Request. go-sdk's client, or its
// connection alone, would decode results, IDs and _meta into Go values.
type legacySession struct {
	legacyFallback
	*http.Request
}

// refusal is an answer with an HTTP error.
type refusal struct{ *http.Response }

func (r refusal) Error() string { return r.Status }

// relay initializes the session and returns the server's response to request.
func (s legacySession) relay(request Request) (*jsonrpc.Response, error) {
	info := request.Meta[mcp.MetaKeyClientInfo]
	if info == nil {
		info, _ = json.Marshal(translate.Bridge)
	}
	versions := mcp.SupportedProtocolVersions()
	params, _ := json.Marshal(map[string]any{
		"protocolVersion": versions[slices.IndexFunc(versions, IsLegacyVersion)], "capabilities": struct{}{}, "clientInfo": info,
	})
	id, _ := jsonrpc.MakeID("initialize")
	reply, err := s.ask(&jsonrpc.Request{ID: id, Method: "initialize", Params: params})
	if err != nil {
		return nil, err
	}
	var server struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools *mcp.ToolCapabilities `json:"tools"`
		} `json:"capabilities"`
		ServerInfo   json.RawMessage `json:"serverInfo"`
		Instructions string          `json:"instructions"`
	}
	if err := cmp.Or(reply.Error, json.Unmarshal(reply.Result, &server)); err != nil {
		return nil, err
	}
	if !IsLegacyVersion(server.ProtocolVersion) {
		return nil, UnsupportedVersion(server.ProtocolVersion, versions)
	}
	s.Header.Set(HeaderProtocolVersion, server.ProtocolVersion)
	if _, err := s.ask(&jsonrpc.Request{Method: "notifications/initialized"}); err != nil {
		return nil, err
	}
	if request.Message.Method == MethodDiscover {
		result, _ := json.Marshal(&mcp.DiscoverResult{
			SupportedVersions: []string{CurrentVersion},
			Capabilities:      translate.Capabilities(&mcp.ServerCapabilities{Tools: server.Capabilities.Tools}),
			Instructions:      server.Instructions,
			Meta:              mcp.Meta{mcp.MetaKeyServerInfo: server.ServerInfo},
		})
		return &jsonrpc.Response{ID: request.Message.ID, Result: translate.Result(result)}, nil
	}
	for _, key := range []string{mcp.MetaKeyProtocolVersion, mcp.MetaKeyClientInfo, mcp.MetaKeyClientCapabilities, "progressToken"} {
		delete(request.Meta, key)
	}
	request.Params["_meta"], _ = json.Marshal(request.Meta)
	if request.Message.Method == MethodCallTool && request.Params["arguments"] == nil {
		request.Params["arguments"] = json.RawMessage(`{}`)
	}
	request.Message.Params, _ = json.Marshal(request.Params)
	reply, err = s.ask(request.Message)
	if err == nil {
		reply.Result = translate.Result(reply.Result)
	}
	return reply, err
}

// ask returns the server's response to request, or nothing to a notification. It
// answers what the server asks meanwhile, which can only ping a client without
// capabilities.
func (s legacySession) ask(request *jsonrpc.Request) (*jsonrpc.Response, error) {
	answer, err := s.send(s.Context(), http.MethodPost, request)
	if err != nil {
		return nil, err
	}
	if answer.StatusCode >= http.StatusBadRequest {
		return nil, refusal{answer}
	}
	defer answer.Body.Close()
	if !request.IsCall() {
		return nil, nil
	}
	if id := answer.Header.Get(headerSession); id != "" {
		s.Header.Set(headerSession, id)
	}
	for message, err := range remote.Messages(answer.Header, answer.Body, s.maxMessageBytes) {
		if err != nil {
			return nil, fmt.Errorf("%s in a legacy MCP session: %w", request.Method, err)
		}
		switch message := message.(type) {
		case *jsonrpc.Response:
			if message.ID == request.ID {
				return message, nil
			}
		case *jsonrpc.Request:
			reply := &jsonrpc.Response{ID: message.ID, Result: json.RawMessage(`{}`)}
			if message.Method != "ping" {
				reply.Result, reply.Error = nil, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "unsupported method: " + message.Method}
			}
			if message.IsCall() {
				s.tell(http.MethodPost, reply)
			}
		}
	}
	return nil, fmt.Errorf("%s in a legacy MCP session: no response with HTTP %d", request.Method, answer.StatusCode)
}

// send sends message, or an empty body, in the session.
func (s legacySession) send(ctx context.Context, method string, message jsonrpc.Message) (*http.Response, error) {
	var body []byte
	if message != nil {
		body, _ = jsonrpc.EncodeMessage(message)
	}
	r, err := http.NewRequestWithContext(ctx, method, s.URL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header = s.Header.Clone()
	return s.base.RoundTrip(r)
}

// tell sends what needs no answer, even if nobody waits for the request's.
func (s legacySession) tell(method string, message jsonrpc.Message) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.Context()), 5*time.Second)
	defer cancel()
	if answer, err := s.send(ctx, method, message); err == nil {
		_ = answer.Body.Close()
	}
}

// end ends the session. If nobody waits for the response to the request with id,
// it cancels that first.
func (s legacySession) end(id jsonrpc.ID) {
	if s.Context().Err() != nil && s.Header.Get(HeaderProtocolVersion) != "" {
		params, _ := json.Marshal(&mcp.CancelledParams{RequestID: id.Raw()})
		s.tell(http.MethodPost, &jsonrpc.Request{Method: "notifications/cancelled", Params: params})
	}
	if s.Header.Get(headerSession) != "" {
		s.tell(http.MethodDelete, nil)
	}
}
