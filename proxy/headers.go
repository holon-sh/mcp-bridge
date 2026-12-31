package proxy

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// The [standard request headers] of the Streamable HTTP transport.
//
// [standard request headers]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#standard-request-headers
const (
	HeaderProtocolVersion = "Mcp-Protocol-Version"
	HeaderMethod          = "Mcp-Method"
	HeaderName            = "Mcp-Name"
)

// paramPrefix begins the headers that carry [x-mcp-header] tool arguments.
//
// [x-mcp-header]: https://modelcontextprotocol.io/specification/2026-07-28/server/tools#x-mcp-header
const paramPrefix = "Mcp-Param-"

type headerProperty struct {
	Header     string                    `json:"x-mcp-header"`
	Properties map[string]headerProperty `json:"properties"`
}

func (p *headerProperty) UnmarshalJSON(schema []byte) error {
	if text := string(schema); text == "true" || text == "false" {
		return nil
	}
	type object headerProperty
	return json.Unmarshal(schema, (*object)(p))
}

// headerArgument is a request argument and the MCP HTTP header that carries it.
type headerArgument struct {
	name  string
	value any
}

// toolArguments returns the header arguments of a tools/call, as declared by
// the called tool's input schema in schemas. A tool that is not listed has none.
func toolArguments(schemas map[string]json.RawMessage, call Request) ([]headerArgument, error) {
	schema, listed := schemas[call.Name]
	if !listed {
		return nil, nil
	}
	return schemaArguments(schema, call.Params["arguments"])
}

func schemaArguments(inputSchema, rawArguments json.RawMessage) ([]headerArgument, error) {
	var schema headerProperty
	if err := json.Unmarshal(inputSchema, &schema); err != nil {
		return nil, err
	}
	var headers []headerArgument
	var collect func(map[string]headerProperty, json.RawMessage)
	collect = func(properties map[string]headerProperty, object json.RawMessage) {
		arguments := map[string]json.RawMessage{}
		in := jsontext.NewDecoder(bytes.NewBuffer(object), json.DefaultOptionsV1())
		for begin, _ := in.ReadToken(); begin.Kind() == '{' && in.PeekKind() == '"'; {
			token, _ := in.ReadToken()
			name := token.String()
			value, _ := in.ReadValue()
			if _, declared := properties[name]; declared {
				end := int(in.InputOffset())
				arguments[name] = object[end-len(value) : end]
			}
		}
		for name, property := range properties {
			if property.Header != "" {
				headers = append(headers, headerArgument{paramPrefix + property.Header, primitive(arguments[name])})
			}
			collect(property.Properties, arguments[name])
		}
	}
	collect(schema.Properties, rawArguments)
	return headers, nil
}

func primitive(value json.RawMessage) (decoded any) {
	if kind := jsontext.Value(value).Kind(); kind == '{' || kind == '[' {
		return value
	}
	_ = json.Unmarshal(value, &decoded)
	return decoded
}

// ListTools lists all of a server's tools, as [Pages] lists tools/list with
// params and request, and fails after 100 pages. It also returns the listing's
// [cache hints]: the shortest ttlMs of its pages, and the private cacheScope if
// any page has it.
//
// [cache hints]: https://modelcontextprotocol.io/specification/2026-07-28/server/utilities/caching
func ListTools(ctx context.Context, params json.RawMessage, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) ([]json.RawMessage, mcp.Cacheable, error) {
	hints := mcp.Cacheable{TTLMs: math.MaxInt}
	var tools []json.RawMessage
	pageCount := 0
	for page, err := range Pages[json.RawMessage](ctx, MethodListTools, "tools", params, func(ctx context.Context, method string, params json.RawMessage) (json.RawMessage, error) {
		if pageCount == 100 {
			return nil, errors.New("upstream tool pagination limit exceeded")
		}
		pageCount++
		result, err := request(ctx, method, params)
		var pageHints mcp.Cacheable
		_ = json.Unmarshal(result, &pageHints)
		hints.TTLMs = min(hints.TTLMs, pageHints.TTLMs)
		if pageHints.CacheScope == "private" {
			hints.CacheScope = "private"
		}
		return result, err
	}) {
		if err != nil {
			return nil, mcp.Cacheable{}, err
		}
		tools = append(tools, page...)
	}
	return tools, hints, nil
}

// Pages lists all pages of an MCP list method, such as tools/list or the skills
// extension's skills/list, preserving the fields of each item that T retains.
//
// The params argument contains the method's parameters; use {} for no options.
// The request callback sends each request and returns its JSON result, whose
// field names the array of items on that page.
//
// Iteration ends after the last page, cancellation, or an error.
func Pages[T any](ctx context.Context, method, field string, params json.RawMessage, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) iter.Seq2[[]T, error] {
	return func(yield func([]T, error) bool) {
		var fields map[string]json.RawMessage
		if _ = json.Unmarshal(params, &fields); fields == nil {
			yield(nil, errors.New(method+" parameters must be an object"))
			return
		}
		seen := map[string]bool{}
		for {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			raw, _ := json.Marshal(fields)
			result, err := request(ctx, method, raw)
			if err != nil {
				yield(nil, err)
				return
			}
			var page map[string]json.RawMessage
			var items []T
			var next struct {
				Cursor string `json:"nextCursor"`
			}
			if json.Unmarshal(result, &page) != nil || json.Unmarshal(page[field], &items) != nil || items == nil || json.Unmarshal(result, &next) != nil {
				yield(nil, errors.New("invalid "+method+" result"))
				return
			}
			if !yield(items, nil) || next.Cursor == "" {
				return
			}
			if seen[next.Cursor] {
				yield(nil, errors.New("repeated "+method+" cursor"))
				return
			}
			seen[next.Cursor] = true
			fields["cursor"], _ = json.Marshal(next.Cursor)
		}
	}
}

// EncodeHeader formats text for use in an MCP HTTP header, preserving Unicode
// characters and whitespace.
func EncodeHeader(text string) string {
	if strings.HasPrefix(text, "=?base64?") || strings.TrimSpace(text) != text || strings.IndexFunc(text, func(c rune) bool { return c < 0x20 || c > 0x7e }) >= 0 {
		return "=?base64?" + base64.StdEncoding.EncodeToString([]byte(text)) + "?="
	}
	return text
}

// ValidateArgumentHeaders checks the [x-mcp-header] argument headers of call,
// a tools/call checked with [ParseRequest], against the input schema of the
// tool it names; other methods have none. request sends the tools/list requests
// that find the tool, and a tool that is not listed has none.
//
// Missing or null arguments require no header. It returns an MCP
// header-mismatch error for a missing, duplicate or invalid argument header,
// and ignores unrelated headers.
//
// It lists the tools for every call; [ToolHeaders] keeps a listing between calls.
//
// [x-mcp-header]: https://modelcontextprotocol.io/specification/2026-07-28/server/tools#x-mcp-header
func ValidateArgumentHeaders(ctx context.Context, headers http.Header, call Request, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) error {
	return new(ToolHeaders).Validate(ctx, headers, call, request)
}

// ToolHeaders checks the argument headers of calls as [ValidateArgumentHeaders]
// does, keeping the tool listing it reads between calls when the listing's
// [cache hints] or a subscription allow it. The zero value is ready to use, and
// a ToolHeaders is safe for concurrent use.
//
// A listing is kept if none of its pages is private: for the shortest ttlMs of
// its pages or, if it was read while subscribed, until Changed or SetSubscribed
// is called. A kept listing decides a call only if it names the tool, declares
// every Mcp-Param header the call carries, and those headers match the call's
// arguments. Otherwise the tools are listed again, so a header that does not
// match its argument is rejected even if the kept listing is out of date.
//
// [cache hints]: https://modelcontextprotocol.io/specification/2026-07-28/server/utilities/caching
type ToolHeaders struct {
	mu         sync.Mutex
	generation uint64
	subscribed bool
	schemas    map[string]json.RawMessage // input schemas by tool name; nil when none are kept
	until      time.Time                  // when the schemas expire, unless subscribed
}

// Validate checks call as [ValidateArgumentHeaders] does, sending tools/list
// requests with request only if the kept listing cannot decide the call.
func (t *ToolHeaders) Validate(ctx context.Context, headers http.Header, call Request, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) error {
	if call.Message.Method != MethodCallTool {
		return nil
	}
	kept := t.kept()
	if _, listed := kept[call.Name]; listed {
		if arguments, err := toolArguments(kept, call); err == nil && declared(headers, arguments) && checkArguments(headers, arguments) == nil {
			return nil
		}
	}
	schemas, err := t.list(ctx, call, request)
	if err != nil {
		return err
	}
	arguments, err := toolArguments(schemas, call)
	if err != nil {
		return err
	}
	return checkArguments(headers, arguments)
}

// Changed discards the kept listing. Call it when the server sends
// notifications/tools/list_changed.
func (t *ToolHeaders) Changed() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.generation++
	t.schemas = nil
}

// SetSubscribed records whether every change to the server's tools reaches
// Changed, which lets a listing be kept past its ttlMs, and discards the kept
// listing. A server sends notifications/tools/list_changed only to a client
// whose subscriptions/listen stream asked for them, or, before MCP 2026-07-28,
// to a client of a server that declares the tools listChanged capability.
func (t *ToolHeaders) SetSubscribed(subscribed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.generation++
	t.schemas, t.subscribed = nil, subscribed
}

func (t *ToolHeaders) kept() map[string]json.RawMessage {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.subscribed && !time.Now().Before(t.until) {
		return nil
	}
	return t.schemas
}

// list lists the input schemas of the tools for call, with its _meta except
// its progress token, and keeps them if it may.
func (t *ToolHeaders) list(ctx context.Context, call Request, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) (map[string]json.RawMessage, error) {
	t.mu.Lock()
	generation, subscribed := t.generation, t.subscribed
	t.mu.Unlock()
	meta := maps.Clone(call.Meta)
	delete(meta, "progressToken")
	params, _ := json.Marshal(map[string]any{"_meta": meta})
	tools, hints, err := ListTools(ctx, params, request)
	if err != nil {
		return nil, err
	}
	schemas := map[string]json.RawMessage{}
	for _, tool := range tools {
		var fields map[string]json.RawMessage
		var name string
		_ = json.Unmarshal(tool, &fields)
		_ = json.Unmarshal(fields["name"], &name)
		if _, seen := schemas[name]; !seen {
			schemas[name] = fields["inputSchema"]
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.generation == generation && hints.CacheScope != "private" && (subscribed || hints.TTLMs > 0) {
		t.schemas, t.until = schemas, time.Now().Add(time.Duration(hints.TTLMs)*time.Millisecond)
	}
	return schemas, nil
}

// declared reports whether arguments include every argument header in headers.
func declared(headers http.Header, arguments []headerArgument) bool {
	for name := range headers {
		name = http.CanonicalHeaderKey(name)
		if strings.HasPrefix(name, paramPrefix) && !slices.ContainsFunc(arguments, func(argument headerArgument) bool { return http.CanonicalHeaderKey(argument.name) == name }) {
			return false
		}
	}
	return true
}

func checkArguments(headers http.Header, arguments []headerArgument) error {
	for _, argument := range arguments {
		name, value := argument.name, argument.value
		if value == nil {
			if len(headers.Values(name)) != 0 {
				return Mismatch(name)
			}
		} else if header, err := headerValue(headers, name); err != nil || !primitiveMatches(value, header) {
			return Mismatch(name)
		}
	}
	return nil
}

func formatPrimitive(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case float64:
		if v == math.Trunc(v) && math.Abs(v) <= 1<<53-1 {
			return strconv.FormatInt(int64(v), 10), true
		}
	}
	return "", false
}

func primitiveMatches(value any, header string) bool {
	if v, ok := value.(float64); ok {
		number, err := strconv.ParseFloat(header, 64)
		return err == nil && v == math.Trunc(v) && math.Abs(v) <= 1<<53-1 && v == number
	}
	text, ok := formatPrimitive(value)
	return ok && header == text
}

// headerValue returns the decoded text of the named MCP header, as
// [EncodeHeader] encodes it. Missing, duplicate, or invalid values return an error.
func headerValue(headers http.Header, name string) (string, error) {
	values := headers.Values(name)
	if len(values) != 1 {
		return "", fmt.Errorf("expected one %s header", name)
	}
	value := values[0]
	if encoded, ok := strings.CutPrefix(value, "=?base64?"); ok {
		encoded, ok = strings.CutSuffix(encoded, "?=")
		if !ok {
			return "", errors.New("invalid encoded header")
		}
		decoded, _ := base64.StdEncoding.DecodeString(encoded)
		if base64.StdEncoding.EncodeToString(decoded) != encoded || !utf8.Valid(decoded) {
			return "", errors.New("invalid encoded header")
		}
		return string(decoded), nil
	}
	if strings.TrimSpace(value) != value || strings.ContainsFunc(value, func(c rune) bool { return c < 0x20 && c != '\t' || c > 0x7e }) {
		return "", errors.New("invalid unencoded header")
	}
	return value, nil
}

// Mismatch returns an MCP header-mismatch error naming the offending header.
func Mismatch(name string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: mcp.CodeHeaderMismatch, Message: "header mismatch: " + name}
}

// ValidateProtocolHeader checks an optional MCP-Protocol-Version header.
// Duplicate headers return HeaderMismatch; an explicit unsupported version
// returns UnsupportedProtocolVersionError with negotiation data. Absence or an
// empty value is allowed for legacy initialization and notifications; calls that
// require the header use [ParseRequest].
func ValidateProtocolHeader(headers http.Header, expected string) *jsonrpc.Error {
	if len(headers.Values(HeaderProtocolVersion)) > 1 {
		return Mismatch(HeaderProtocolVersion)
	}
	if version := headers.Get(HeaderProtocolVersion); version != "" && version != expected {
		return UnsupportedVersion(version, []string{expected})
	}
	return nil
}

// ParseHeaders checks the [standard request headers] of a request without its
// body, for intermediaries that route on them. It returns the method and the
// decoded name, empty for methods without one, or a protocol error describing
// the invalid header.
//
// [standard request headers]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#standard-request-headers
func ParseHeaders(headers http.Header, expected string) (method, name string, issue *jsonrpc.Error) {
	if issue := ValidateProtocolHeader(headers, expected); issue != nil {
		return "", "", issue
	}
	if headers.Get(HeaderProtocolVersion) == "" {
		return "", "", Mismatch(HeaderProtocolVersion)
	}
	if len(headers.Values(HeaderMethod)) != 1 {
		return "", "", Mismatch(HeaderMethod)
	}
	method = headers.Get(HeaderMethod)
	if _, named := nameFields[method]; !named {
		if len(headers.Values(HeaderName)) != 0 {
			return "", "", Mismatch(HeaderName)
		}
		return method, "", nil
	}
	if name, err := headerValue(headers, HeaderName); err == nil && name != "" {
		return method, name, nil
	}
	return "", "", Mismatch(HeaderName)
}

// Request is an MCP request whose body agrees with its [standard request
// headers]. Name is the value of the Mcp-Name header, and Params and Meta hold
// the request's params and its [_meta].
//
// [standard request headers]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#standard-request-headers
// [_meta]: https://modelcontextprotocol.io/specification/2026-07-28/basic#_meta
type Request struct {
	Message *jsonrpc.Request
	Name    string
	Params  map[string]json.RawMessage
	Meta    map[string]json.RawMessage
}

// ParseRequest parses an MCP request for an intermediary, checking it against
// its headers as [server validation] requires. [x-mcp-header] arguments are
// checked by [ValidateArgumentHeaders] or [ToolHeaders].
//
// On failure it returns the protocol error to answer with, and a Request
// holding as much of the message as it could parse, so the answer can carry
// the request's ID.
//
// [server validation]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#server-validation
// [x-mcp-header]: https://modelcontextprotocol.io/specification/2026-07-28/server/tools#x-mcp-header
func ParseRequest(headers http.Header, message jsonrpc.Message, expected string) (Request, *jsonrpc.Error) {
	req, _ := message.(*jsonrpc.Request)
	if req == nil || !req.IsCall() {
		return Request{Message: req}, &jsonrpc.Error{Code: jsonrpc.CodeInvalidRequest, Message: "expected an MCP request"}
	}
	parsed := Request{Message: req, Params: map[string]json.RawMessage{}}
	if req.Params != nil && (json.Unmarshal(req.Params, &parsed.Params) != nil || parsed.Params == nil) {
		return Request{Message: req}, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "params must be an object"}
	}
	_ = json.Unmarshal(parsed.Params["_meta"], &parsed.Meta)
	method, name, issue := ParseHeaders(headers, expected)
	if issue != nil {
		return parsed, issue
	}
	var version string
	_ = json.Unmarshal(parsed.Meta[mcp.MetaKeyProtocolVersion], &version)
	if version != expected {
		return parsed, Mismatch(HeaderProtocolVersion)
	}
	var info struct {
		mcp.Implementation
		Icons []checkedIcon `json:"icons"`
	}
	var capabilities map[string]json.RawMessage
	_ = json.Unmarshal(parsed.Meta[mcp.MetaKeyClientCapabilities], &capabilities)
	rawInfo := parsed.Meta[mcp.MetaKeyClientInfo]
	if capabilities == nil || rawInfo != nil && (json.Unmarshal(rawInfo, &info) != nil || info.Name == "" || info.Version == "") {
		return parsed, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid clientInfo or clientCapabilities"}
	}
	if method != req.Method {
		return parsed, Mismatch(HeaderMethod)
	}
	body, issue := requestName(method, parsed.Params)
	if issue != nil {
		return parsed, issue
	}
	if body.value != nil && body.value != name {
		return parsed, Mismatch(HeaderName)
	}
	parsed.Name = name
	return parsed, nil
}

// checkedIcon does not keep the icon, which would take 70 times its text.
type checkedIcon struct{}

func (checkedIcon) UnmarshalJSONFrom(in *jsontext.Decoder) error {
	return jsonv2.UnmarshalDecode(in, new(mcp.Icon))
}

// SetHeaders sets the [request metadata headers] for req, looking up tools/call
// schemas with request as [ValidateArgumentHeaders] does.
//
// [request metadata headers]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#request-metadata
func SetHeaders(ctx context.Context, headers http.Header, req *jsonrpc.Request, request func(context.Context, string, json.RawMessage) (json.RawMessage, error)) error {
	return setHeaders(headers, req, func(call Request) ([]headerArgument, error) {
		if req.Method != MethodCallTool {
			return nil, nil
		}
		_ = json.Unmarshal(call.Params["_meta"], &call.Meta)
		schemas, err := new(ToolHeaders).list(ctx, call, request)
		if err != nil {
			return nil, err
		}
		return toolArguments(schemas, call)
	})
}

// SetToolHeaders sets the [request metadata headers] for req as [SetHeaders]
// does, with inputSchema as the input schema of the tool a tools/call names.
// A nil inputSchema sets no argument headers.
//
// [request metadata headers]: https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#request-metadata
func SetToolHeaders(headers http.Header, req *jsonrpc.Request, inputSchema json.RawMessage) error {
	return setHeaders(headers, req, func(call Request) ([]headerArgument, error) {
		if inputSchema == nil {
			return nil, nil
		}
		return schemaArguments(inputSchema, call.Params["arguments"])
	})
}

func setHeaders(headers http.Header, req *jsonrpc.Request, tool func(Request) ([]headerArgument, error)) error {
	call := Request{Message: req}
	_ = json.Unmarshal(req.Params, &call.Params)
	name, issue := requestName(req.Method, call.Params)
	if issue != nil {
		return issue
	}
	call.Name, _ = name.value.(string)
	arguments, err := tool(call)
	if err != nil {
		return err
	}
	set := http.Header{HeaderMethod: {req.Method}}
	for _, argument := range append([]headerArgument{name}, arguments...) {
		if argument.value == nil {
			continue
		}
		text, ok := formatPrimitive(argument.value)
		if !ok {
			return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid MCP header argument"}
		}
		set.Set(argument.name, EncodeHeader(text))
	}
	maps.Copy(headers, set)
	return nil
}

// nameFields holds, for each method that carries a name in the Mcp-Name
// header, the params field that holds it, including the [Tasks] and [Events]
// extensions' methods.
//
// [Tasks]: https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks#streamable-http-routing-headers
// [Events]: https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/seps/3415-events-extension.md#streamable-http-routing-headers
var nameFields = map[string]string{
	MethodCallTool:       "name",
	MethodGetPrompt:      "name",
	MethodReadResource:   "uri",
	"tasks/get":          "taskId",
	"tasks/update":       "taskId",
	"tasks/cancel":       "taskId",
	"events/poll":        "name",
	"events/stream":      "name",
	"events/subscribe":   "name",
	"events/unsubscribe": "name",
}

func requestName(method string, params map[string]json.RawMessage) (headerArgument, *jsonrpc.Error) {
	field, ok := nameFields[method]
	if !ok {
		return headerArgument{name: HeaderName}, nil
	}
	var name string
	if _ = json.Unmarshal(params[field], &name); name == "" {
		return headerArgument{}, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "missing " + field}
	}
	return headerArgument{HeaderName, name}, nil
}
