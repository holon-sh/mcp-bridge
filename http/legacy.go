package mcphttp

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"

	"github.com/holon-sh/mcp-bridge/internal/remote"
	"github.com/holon-sh/mcp-bridge/internal/translate"
	"github.com/holon-sh/mcp-bridge/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// WithLegacyClients lets clients of the 2025 Streamable HTTP protocol versions
// use next, a handler for the current version, without sessions. next receives
// each of their requests as a current request with the same credentials.
// Current requests reach next unchanged.
//
// tool returns the input schema of the tool that a 2025 tools/call names. It
// receives r, the current request next then receives, with its method and name
// headers set, and call, the parsed request. The schema is read only for the
// call's [x-mcp-header] arguments, which are sent as headers; a nil schema sends
// none, and next answers the call either way. An error from tool answers the
// call instead of next.
//
// Authentication must wrap this handler. A 2025 request body larger than
// maxMessageBytes is rejected. Responses from next, including streams and
// HTTP errors, reach the client, but only messages of up to maxMessageBytes are
// translated: a larger one passes on as it is, and a larger answer to the
// discovery that initializes a client fails.
//
// 2025 clients cannot receive server-initiated requests or subscriptions, and
// next does not see the capabilities they declare.
//
// [x-mcp-header]: https://modelcontextprotocol.io/specification/2026-07-28/server/tools#x-mcp-header
func WithLegacyClients(next http.Handler, maxMessageBytes int64, tool func(r *http.Request, call proxy.Request) (json.RawMessage, error)) http.Handler {
	server := mcp.NewServer(translate.Bridge, &mcp.ServerOptions{SupportedProtocolVersions: legacyHTTPVersions})
	lifecycle := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	origins := http.NewCrossOriginProtection()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A request without a [protocol version header] uses 2025-03-26.
		//
		// [protocol version header]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#request-metadata
		if !slices.Contains(legacyHTTPVersions, cmp.Or(r.Header.Get(proxy.HeaderProtocolVersion), "2025-03-26")) {
			next.ServeHTTP(w, r)
			return
		}
		if err := origins.Check(r); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		request := &jsonrpc.Request{}
		if r.Method == http.MethodPost {
			msg := ReadMessage(w, r, maxMessageBytes)
			if msg == nil {
				return
			}
			if call, _ := msg.(*jsonrpc.Request); call != nil && call.IsCall() {
				request = call
			}
		}
		switch request.Method {
		case "", "ping":
			lifecycle.ServeHTTP(w, r)
		case "initialize":
			initializeLegacy(w, r, next, lifecycle, maxMessageBytes, request)
		default:
			forwardLegacy(w, r, next, tool, maxMessageBytes, request)
		}
	})
}

var legacyHTTPVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26"}

func initializeLegacy(w http.ResponseWriter, r *http.Request, next, lifecycle http.Handler, maxMessageBytes int64, request *jsonrpc.Request) {
	params, _ := json.Marshal(&mcp.DiscoverParams{Meta: clientMeta()})
	discovery, reply := record(next, currentRequest(r, &jsonrpc.Request{ID: request.ID, Method: proxy.MethodDiscover, Params: params}), maxMessageBytes)
	switch {
	case reply == nil && discovery.Code == http.StatusOK:
		WriteError(w, 502, request.ID, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "invalid server/discover reply"})
		return
	case reply == nil || reply.Error != nil:
		copyResponse(w, discovery)
		return
	}
	var discovered struct {
		Capabilities struct {
			mcp.ServerCapabilities
			Experimental struct{}  `json:"experimental,omitzero"`
			Events       *struct{} `json:"events,omitempty"`
			Extensions   struct {
				UI     json.RawMessage `json:"io.modelcontextprotocol/ui,omitempty"`
				Events *struct{}       `json:"io.modelcontextprotocol/events,omitempty"`
			} `json:"extensions,omitzero"`
		} `json:"capabilities"`
		Instructions string `json:"instructions"`
		Meta         struct {
			ServerInfo *json.RawMessage `json:"io.modelcontextprotocol/serverInfo"`
		} `json:"_meta"`
	}
	if json.Unmarshal(reply.Result, &discovered) != nil {
		WriteError(w, 502, request.ID, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "invalid server/discover result"})
		return
	}
	response, reply := record(lifecycle, r, maxMessageBytes)
	if reply != nil && reply.Error == nil {
		capabilities := &discovered.Capabilities.ServerCapabilities
		*capabilities = *translate.Capabilities(capabilities)
		var result struct {
			mcp.InitializeResult
			Capabilities any              `json:"capabilities"`
			ServerInfo   *json.RawMessage `json:"serverInfo"`
		}
		_ = json.Unmarshal(reply.Result, &result)
		result.Capabilities, result.Instructions = discovered.Capabilities, discovered.Instructions
		result.ServerInfo = cmp.Or(discovered.Meta.ServerInfo, result.ServerInfo)
		reply.Result, _ = json.Marshal(result)
		data, _ := jsonrpc.EncodeMessage(reply)
		response.Body = bytes.NewBuffer(data)
	}
	copyResponse(w, response)
}

func forwardLegacy(w http.ResponseWriter, r *http.Request, next http.Handler, tool func(*http.Request, proxy.Request) (json.RawMessage, error), maxMessageBytes int64, request *jsonrpc.Request) {
	params := map[string]json.RawMessage{}
	var meta map[string]json.RawMessage
	if _ = json.Unmarshal(request.Params, &params); params == nil {
		WriteError(w, 400, request.ID, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "params must be an object"})
		return
	}
	_ = json.Unmarshal(params["_meta"], &meta)
	bridge, _ := json.Marshal(clientMeta())
	_ = json.Unmarshal(bridge, &meta)
	params["_meta"], _ = json.Marshal(meta)
	request.Params, _ = json.Marshal(params)
	r = currentRequest(r, request)
	err := proxy.SetToolHeaders(r.Header, request, nil)
	if err == nil && request.Method == proxy.MethodCallTool {
		call := proxy.Request{Message: request, Params: params, Meta: meta}
		_ = json.Unmarshal(params["name"], &call.Name)
		var schema json.RawMessage
		if schema, err = tool(r, call); err == nil {
			err = proxy.SetToolHeaders(r.Header, request, schema)
		}
	}
	switch {
	case err != nil:
		writeHeaderError(w, request.ID, err)
	case request.Method == proxy.MethodListTools || request.Method == proxy.MethodCallTool:
		results := &legacyResults{ResponseWriter: w, limit: int(maxMessageBytes)}
		next.ServeHTTP(results, r)
		_ = results.pass(results.legacy())
	default:
		next.ServeHTTP(w, r)
	}
}

// legacyResults writes the messages of up to limit bytes in an answer for a 2025
// client, and what is larger as it is. What follows the start of such a message
// is no message by itself, so it is written as it is too.
type legacyResults struct {
	http.ResponseWriter
	limit int
	body  []byte
}

func (w *legacyResults) WriteHeader(status int) {
	w.Header().Del("Content-Length")
	w.ResponseWriter.WriteHeader(status)
}

func (w *legacyResults) Write(data []byte) (int, error) {
	w.Header().Del("Content-Length")
	events := remote.IsEventStream(w.Header())
	for line := range bytes.Lines(data) {
		var err error
		if len(w.body)+len(line) > w.limit {
			err = w.pass(w.body, line)
		} else if w.body = append(w.body, line...); events && (bytes.HasSuffix(w.body, []byte("\n\n")) || bytes.HasSuffix(w.body, []byte("\n\r\n"))) {
			err = w.pass(w.legacy())
		}
		if err != nil {
			return 0, err
		}
	}
	return len(data), nil
}

// pass writes text, which holds what body did.
func (w *legacyResults) pass(text ...[]byte) error {
	_, err := (*net.Buffers)(&text).WriteTo(w.ResponseWriter)
	w.body = w.body[:0]
	return err
}

// legacy returns body with a response in it translated.
func (w *legacyResults) legacy() []byte {
	reply := remote.Reply(w.Header(), bytes.NewReader(w.body), math.MaxInt)
	if reply == nil {
		return w.body
	}
	result := translate.StructuredOutput(reply.Result)
	if bytes.Equal(result, reply.Result) {
		return w.body
	}
	reply.Result = result
	data, _ := jsonrpc.EncodeMessage(reply)
	if remote.IsEventStream(w.Header()) {
		return fmt.Appendf(nil, "data: %s\n\n", data)
	}
	return data
}

func (w *legacyResults) Flush() {
	w.Header().Del("Content-Length")
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *legacyResults) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func copyResponse(w http.ResponseWriter, response *httptest.ResponseRecorder) {
	maps.Copy(w.Header(), response.Header())
	w.Header().Del("Content-Length")
	w.WriteHeader(response.Code)
	_, _ = response.Body.WriteTo(w)
}

func currentRequest(r *http.Request, request *jsonrpc.Request) *http.Request {
	r = r.Clone(r.Context())
	maps.DeleteFunc(r.Header, func(key string, _ []string) bool { return strings.HasPrefix(strings.ToLower(key), "mcp-") })
	r.Header.Set(proxy.HeaderProtocolVersion, proxy.CurrentVersion)
	r.Header.Set(proxy.HeaderMethod, request.Method)
	body, _ := jsonrpc.EncodeMessage(request)
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	return r
}

// record returns the first limit bytes of next's answer to r, and the response
// in them.
func record(next http.Handler, r *http.Request, limit int64) (*httptest.ResponseRecorder, *jsonrpc.Response) {
	answer := httptest.NewRecorder()
	next.ServeHTTP(&recorder{answer, int(limit)}, r)
	if answer.Code != http.StatusOK {
		return answer, nil
	}
	return answer, remote.Reply(answer.Header(), bytes.NewReader(answer.Body.Bytes()), math.MaxInt)
}

type recorder struct {
	*httptest.ResponseRecorder
	limit int
}

func (r *recorder) Write(data []byte) (int, error) {
	_, _ = r.ResponseRecorder.Write(data[:min(len(data), r.limit-r.Body.Len())])
	return len(data), nil
}

func (r *recorder) WriteString(data string) (int, error) { return r.Write([]byte(data)) }
