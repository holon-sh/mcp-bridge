package mcphttp

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"math"
	"mime"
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
// maxMessageBytes is rejected. Responses from next of any size, including
// streams and HTTP errors, pass on to the client as they arrive, and the bridge
// keeps at most maxMessageBytes of one. So a discovery over maxMessageBytes
// fails, as does a call whose structuredContent is over it, is not an object
// and comes before its content. A tool loses an outputSchema over it.
//
// 2025 clients cannot receive server-initiated requests or subscriptions, and
// next does not see the capabilities they declare.
//
// [x-mcp-header]: https://modelcontextprotocol.io/specification/2026-07-28/server/tools#x-mcp-header
func WithLegacyClients(next http.Handler, maxMessageBytes int64, tool func(r *http.Request, call proxy.Request) (json.RawMessage, error)) http.Handler {
	lifecycle := legacyLifecycle(mcp.NewServer(translate.Bridge, &mcp.ServerOptions{SupportedProtocolVersions: legacyHTTPVersions}))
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
			forwardLegacy(w, r, next, maxMessageBytes, tool, request)
		}
	})
}

var legacyHTTPVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26"}

func legacyLifecycle(server *mcp.Server) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
}

func initializeLegacy(w http.ResponseWriter, r *http.Request, next, lifecycle http.Handler, maxMessageBytes int64, request *jsonrpc.Request) {
	params, _ := json.Marshal(&mcp.DiscoverParams{Meta: clientMeta()})
	discovery := &recorder{httptest.NewRecorder(), maxMessageBytes}
	next.ServeHTTP(discovery, currentRequest(r, &jsonrpc.Request{ID: request.ID, Method: proxy.MethodDiscover, Params: params}))
	reply := recordedReply(discovery.ResponseRecorder)
	switch {
	case discovery.left < 0 || reply == nil && discovery.Code == http.StatusOK:
		WriteError(w, 502, request.ID, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "invalid server/discover reply"})
		return
	case reply == nil || reply.Error != nil:
		copyResponse(w, discovery.ResponseRecorder)
		return
	}
	var discovered struct {
		Capabilities struct {
			translate.ServerCapabilities
			Events json.RawMessage `json:"events"`
		} `json:"capabilities"`
		Instructions json.RawMessage `json:"instructions"`
		Meta         struct {
			ServerInfo json.RawMessage `json:"io.modelcontextprotocol/serverInfo"`
		} `json:"_meta"`
	}
	if json.Unmarshal(reply.Result, &discovered) != nil {
		WriteError(w, 502, request.ID, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "invalid server/discover result"})
		return
	}
	response := httptest.NewRecorder()
	lifecycle.ServeHTTP(response, r)
	if reply := recordedReply(response); reply != nil && reply.Error == nil {
		capabilities := struct {
			*mcp.ServerCapabilities
			Events json.RawMessage `json:"events,omitempty"`
		}{ServerCapabilities: discovered.Capabilities.Kept()}
		if discovered.Capabilities.Extensions[eventsExtension] != nil {
			capabilities.AddExtension(eventsExtension, nil)
		}
		if discovered.Capabilities.Events != nil {
			capabilities.Events = json.RawMessage(`{}`)
		}
		var fields map[string]json.RawMessage
		_ = json.Unmarshal(reply.Result, &fields)
		fields["capabilities"], _ = json.Marshal(capabilities)
		if discovered.Instructions != nil {
			fields["instructions"] = discovered.Instructions
		}
		if discovered.Meta.ServerInfo != nil {
			fields["serverInfo"] = discovered.Meta.ServerInfo
		}
		reply.Result, _ = json.Marshal(fields)
		data, _ := jsonrpc.EncodeMessage(reply)
		response.Body = bytes.NewBuffer(data)
	}
	copyResponse(w, response)
}

// recorder keeps an answer of at most left bytes.
type recorder struct {
	*httptest.ResponseRecorder
	left int64
}

func (r *recorder) Write(data []byte) (int, error) {
	if r.left -= int64(len(data)); r.left < 0 {
		return 0, translate.ErrTooLarge
	}
	return r.ResponseRecorder.Write(data)
}

func (r *recorder) WriteString(data string) (int, error) { return r.Write([]byte(data)) }

const eventsExtension = "io.modelcontextprotocol/events"

func forwardLegacy(w http.ResponseWriter, r *http.Request, next http.Handler, maxMessageBytes int64, tool func(*http.Request, proxy.Request) (json.RawMessage, error), request *jsonrpc.Request) {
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
		defer results.close()
		next.ServeHTTP(results, r)
	default:
		next.ServeHTTP(w, r)
	}
}

type legacyResults struct {
	http.ResponseWriter
	limit int
	body  *translate.Writer
}

func (w *legacyResults) WriteHeader(status int) {
	w.Header().Del("Content-Length")
	w.ResponseWriter.WriteHeader(status)
}

func (w *legacyResults) Write(data []byte) (int, error) {
	if w.body == nil {
		w.Header().Del("Content-Length")
		w.body = translate.ForLegacyClient(w.ResponseWriter, stream(w.Header()), w.limit)
	}
	return w.body.Write(data)
}

func (w *legacyResults) Flush() {
	w.Header().Del("Content-Length")
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *legacyResults) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *legacyResults) close() {
	if w.body != nil {
		_ = w.body.Close()
	}
}

func stream(header http.Header) bool {
	media, _, _ := mime.ParseMediaType(header.Get("Content-Type"))
	return media == "text/event-stream"
}

func copyResponse(w http.ResponseWriter, response *httptest.ResponseRecorder) {
	maps.Copy(w.Header(), response.Header())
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

func recordedReply(response *httptest.ResponseRecorder) *jsonrpc.Response {
	if response.Code != http.StatusOK {
		return nil
	}
	return decodeReply(response.Header(), response.Body.Bytes())
}

func decodeReply(header http.Header, body []byte) *jsonrpc.Response {
	if stream(header) {
		return remote.Reply(bytes.NewReader(body), math.MaxInt)
	}
	message, _ := jsonrpc.DecodeMessage(bytes.TrimSpace(body))
	reply, _ := message.(*jsonrpc.Response)
	return reply
}
