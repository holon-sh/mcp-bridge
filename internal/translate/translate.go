// Package translate decides which MCP features survive translation between a
// current and a legacy session.
package translate

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Bridge identifies the bridge when it speaks for a client or server, at the
// version of this module that the running program was built with.
var Bridge = &mcp.Implementation{Name: "mcp-bridge", Version: "(devel)"}

func init() {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, module := range append([]*debug.Module{&info.Main}, info.Deps...) {
			if module.Path == "github.com/holon-sh/mcp-bridge" && module.Version != "" {
				Bridge.Version = strings.TrimPrefix(module.Version, "v")
			}
		}
	}
}

// Result returns result with the fields that every current result has.
func Result(result json.RawMessage) json.RawMessage { return translated(result, current) }

// StructuredOutput returns a tools/list or tools/call result without the output that 2025 clients cannot read.
func StructuredOutput(result json.RawMessage) json.RawMessage { return translated(result, legacy) }

// ForCurrentClient returns the JSON answer in body with its result as [Result] has it.
func ForCurrentClient(body io.ReadCloser, limit int) io.ReadCloser {
	return newReader(body, &copier{limit: limit}, func(c *copier) { c.message(current) })
}

// FromLegacyServer returns the response to the request with id, alone and with its result as [Result] has it, from the
// answer in body. It gives each request of the server's own to ask.
func FromLegacyServer(body io.ReadCloser, events bool, limit int, id json.RawMessage, ask func(id json.RawMessage, method string)) io.ReadCloser {
	return newReader(body, &copier{events: events, only: true, limit: limit}, func(c *copier) {
		var asked json.RawMessage
		var method string
		message := object{copier: c}
		for key := range message.members {
			if c.skip() == 'n' {
				c.divert(io.Discard, c.value)
				continue
			}
			switch key {
			case `"result"`, `"error"`:
				c.write(slices.Concat([]byte(`{"jsonrpc":"2.0","id":`), id, []byte(","+key+":")))
				if key == `"result"` && c.skip() == '{' {
					current(c)
				} else {
					c.value()
				}
				c.write([]byte("}"))
				c.fail(errFound)
			case `"id"`:
				asked = c.keep(c.value)
			case `"method"`:
				_ = json.Unmarshal(c.keep(c.value), &method)
			default:
				c.divert(io.Discard, c.value)
			}
		}
		if asked != nil && method != "" {
			ask(asked, method)
		}
	})
}

// ForLegacyClient returns a writer that copies an answer to out with its results as [StructuredOutput] has them. It
// leaves out an output schema over limit bytes, and fails with [ErrTooLarge] if a value it has to keep is.
func ForLegacyClient(out io.Writer, events bool, limit int) *Writer {
	return newWriter(out, &copier{events: events, limit: limit}, func(c *copier) { c.message(legacy) })
}

func translated(result json.RawMessage, copy func(*copier)) json.RawMessage {
	var out bytes.Buffer
	c := &copier{in: bufio.NewReader(bytes.NewReader(result)), out: &out, limit: math.MaxInt}
	if c.skip() != '{' {
		return result
	}
	if copy(c); c.err != nil {
		return result
	}
	return out.Bytes()
}

// current adds to a result what a legacy one lacks. A legacy result is complete and carries no caching hints, so it is
// private to the caller and immediately stale.
func current(c *copier) {
	result, isCurrent := object{copier: c}, false
	hints := map[string][]byte{}
	for key := range result.members {
		if key == `"cacheScope"` || key == `"ttlMs"` {
			hints[key] = c.keep(c.value)
			continue
		}
		isCurrent = isCurrent || key == `"resultType"`
		result.put(key)
		c.value()
	}
	if !isCurrent {
		hints = map[string][]byte{`"resultType"`: []byte(`"complete"`), `"cacheScope"`: []byte(`"private"`), `"ttlMs"`: []byte(`0`)}
	}
	for _, key := range slices.Sorted(maps.Keys(hints)) {
		result.put(key)
		c.write(hints[key])
	}
	result.close()
}

// legacy leaves out a schema or an output that is not an object. Such an output is the text of a result without content.
func legacy(c *copier) {
	result, filled := object{copier: c}, false
	var content, output []byte
	text := func(copy func()) {
		filled = true
		result.put(`"content"`)
		c.write([]byte(`[{"type":"text","text":"`))
		c.divert(quoted{c.out}, copy)
		c.write([]byte(`"}]`))
	}
	for key := range result.members {
		b := c.skip()
		switch {
		case key == `"structuredContent"` && (filled && b != '{' || b == 'n'):
			c.divert(io.Discard, c.value)
		case key == `"structuredContent"` && b != '{' && content != nil:
			text(c.value)
		case key == `"structuredContent"` && b != '{':
			output = c.keep(c.value)
		case key == `"content"` && b == '[':
			c.drop(1)
			if c.skip() == ']' {
				c.drop(1)
				content = []byte("[]")
				break
			}
			filled = true
			result.put(key)
			c.write([]byte("["))
			c.rest()
		case key == `"content"`:
			content = c.keep(c.value)
		case key == `"tools"` && b == '[':
			result.put(key)
			tools(c)
		default:
			result.put(key)
			c.value()
		}
	}
	switch {
	case filled:
	case output != nil:
		text(func() { c.write(output) })
	case content != nil:
		result.put(`"content"`)
		c.write(content)
	}
	result.close()
}

// quoted writes JSON text as part of a JSON string.
type quoted struct{ io.Writer }

var quote = strings.NewReplacer(`"`, `\"`, `\`, `\\`, "\n", `\n`, "\r", `\r`, "\t", `\t`)

func (q quoted) Write(p []byte) (int, error) {
	_, err := quote.WriteString(q.Writer, string(p))
	return len(p), err
}

func tools(c *copier) {
	c.copy(1)
	for first := true; c.err == nil; first = false {
		b := c.skip()
		if b == ',' {
			c.drop(1)
			b = c.skip()
		}
		if b == ']' || b == '}' {
			c.copy(1)
			return
		}
		if !first {
			c.write([]byte(","))
		}
		if b != '{' {
			c.value()
			continue
		}
		tool := object{copier: c}
		for key := range tool.members {
			if key == `"outputSchema"` {
				var schema struct{ Type string }
				text, over := c.hold(c.value)
				if over || json.Unmarshal(text, &schema) != nil || schema.Type != "object" {
					continue
				}
				tool.put(key)
				c.write(text)
				continue
			}
			tool.put(key)
			c.value()
		}
		tool.close()
	}
}

const appExtension = "io.modelcontextprotocol/ui"

// ServerCapabilities decodes what [Capabilities] keeps, and leaves the settings of the MCP Apps extension undecoded.
type ServerCapabilities struct {
	mcp.ServerCapabilities
	Experimental json.RawMessage            `json:"experimental"`
	Extensions   map[string]json.RawMessage `json:"extensions"`
}

// Kept returns c as [Capabilities] keeps it.
func (c ServerCapabilities) Kept() *mcp.ServerCapabilities {
	upstream := c.ServerCapabilities
	if settings, ok := c.Extensions[appExtension]; ok {
		upstream.Extensions = map[string]any{appExtension: settings}
	}
	return Capabilities(&upstream)
}

// AppExtension keeps only the MCP Apps extension, which works through plain
// resource reads.
func AppExtension(extensions map[string]any) map[string]any {
	if settings, ok := extensions[appExtension]; ok {
		return map[string]any{appExtension: settings}
	}
	return nil
}

// Capabilities keeps whether upstream serves tools, prompts and resources, its
// completions, and the MCP Apps extension. List-changed and subscribe flags are
// dropped: the two protocols deliver those notifications differently.
func Capabilities(upstream *mcp.ServerCapabilities) *mcp.ServerCapabilities {
	upstream = cmp.Or(upstream, &mcp.ServerCapabilities{})
	caps := &mcp.ServerCapabilities{Completions: upstream.Completions, Extensions: AppExtension(upstream.Extensions)}
	if upstream.Tools != nil {
		caps.Tools = &mcp.ToolCapabilities{}
	}
	if upstream.Prompts != nil {
		caps.Prompts = &mcp.PromptCapabilities{}
	}
	if upstream.Resources != nil {
		caps.Resources = &mcp.ResourceCapabilities{}
	}
	return caps
}
