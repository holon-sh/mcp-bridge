// Package translate decides which MCP features survive translation between a
// current and a legacy session.
package translate

import (
	"cmp"
	"encoding/json"
	"runtime/debug"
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

// Result returns a legacy result with the fields every current result has, or
// result itself if it already has them. A legacy result is complete and carries
// no caching hints, so it is private to the caller and immediately stale.
func Result(result json.RawMessage) json.RawMessage {
	var fields map[string]json.RawMessage
	if json.Unmarshal(result, &fields) != nil || fields == nil || fields["resultType"] != nil {
		return result
	}
	fields["resultType"] = json.RawMessage(`"complete"`)
	fields["cacheScope"] = json.RawMessage(`"private"`)
	fields["ttlMs"] = json.RawMessage(`0`)
	current, _ := json.Marshal(fields)
	return current
}

func StructuredOutput(result json.RawMessage) json.RawMessage {
	fields := object(result)
	changed := false
	var tools []map[string]json.RawMessage
	if json.Unmarshal(fields["tools"], &tools) == nil {
		for _, tool := range tools {
			if schema, ok := tool["outputSchema"]; ok && string(object(schema)["type"]) != `"object"` {
				delete(tool, "outputSchema")
				changed = true
			}
		}
		if changed {
			fields["tools"], _ = json.Marshal(tools)
		}
	}
	if content, ok := fields["structuredContent"]; ok && content[0] != '{' {
		var blocks []json.RawMessage
		if _ = json.Unmarshal(fields["content"], &blocks); len(blocks) == 0 && string(content) != "null" {
			fields["content"], _ = json.Marshal([]mcp.Content{&mcp.TextContent{Text: string(content)}})
		}
		delete(fields, "structuredContent")
		changed = true
	}
	if !changed {
		return result
	}
	legacy, _ := json.Marshal(fields)
	return legacy
}

func object(value json.RawMessage) map[string]json.RawMessage {
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(value, &fields)
	return fields
}

const appExtension = "io.modelcontextprotocol/ui"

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
