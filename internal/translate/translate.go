// Package translate decides which MCP features survive translation between a
// current and a legacy session.
package translate

import (
	"bytes"
	"cmp"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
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

// verbatim reads and writes the text of values that stay undecoded as it is.
var verbatim = jsonv2.JoinOptions(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true), jsontext.PreserveRawStrings(true))

// Result returns a legacy result with the fields every current result has, or
// result itself if it already has them. A legacy result is complete and carries
// no caching hints, so it is private to the caller and immediately stale.
func Result(result json.RawMessage) json.RawMessage {
	var fields struct {
		ResultType jsontext.Value `json:"resultType"`
		CacheScope jsontext.Value `json:"cacheScope"`
		TTLMs      jsontext.Value `json:"ttlMs"`
		Rest       jsontext.Value `json:",embed"`
	}
	if jsontext.Value(result).Kind() != '{' || jsonv2.Unmarshal(result, &fields, verbatim) != nil || fields.ResultType != nil {
		return result
	}
	fields.ResultType, fields.CacheScope, fields.TTLMs = jsontext.Value(`"complete"`), jsontext.Value(`"private"`), jsontext.Value(`0`)
	current, _ := jsonv2.Marshal(fields, verbatim)
	return current
}

// StructuredOutput returns a tools/list or tools/call result without the
// structured output that a legacy client cannot read, which is any but an object.
// A call's becomes text if the result has no other content.
func StructuredOutput(result json.RawMessage) json.RawMessage {
	var fields struct {
		Tools             jsontext.Value `json:"tools,omitzero"`
		Content           jsontext.Value `json:"content,omitzero"`
		StructuredContent jsontext.Value `json:"structuredContent,omitzero"`
		Rest              jsontext.Value `json:",embed"`
	}
	if jsonv2.Unmarshal(result, &fields, verbatim) != nil {
		return result
	}
	tools, changed := objectOutputs(fields.Tools)
	fields.Tools = tools
	if content := fields.StructuredContent; content != nil && content.Kind() != '{' {
		var blocks [1]json.RawMessage
		if _ = json.Unmarshal(fields.Content, &blocks); blocks[0] == nil && content.Kind() != 'n' {
			fields.Content, _ = json.Marshal([]mcp.Content{&mcp.TextContent{Text: string(content)}})
		}
		fields.StructuredContent, changed = nil, true
	}
	if !changed {
		return result
	}
	legacy, _ := jsonv2.Marshal(fields, verbatim)
	return legacy
}

// objectOutputs drops the output schemas in tools that are not of objects.
func objectOutputs(tools jsontext.Value) (_ jsontext.Value, changed bool) {
	var kept bytes.Buffer
	in, out := jsontext.NewDecoder(bytes.NewBuffer(tools), verbatim), jsontext.NewEncoder(&kept, verbatim)
	if list, err := in.ReadToken(); err != nil || list.Kind() != '[' {
		return tools, false
	}
	_ = out.WriteToken(jsontext.BeginArray)
	for in.PeekKind() != ']' {
		var tool struct {
			OutputSchema jsontext.Value `json:"outputSchema,omitzero"`
			Rest         jsontext.Value `json:",embed"`
		}
		if jsonv2.UnmarshalDecode(in, &tool) != nil {
			return tools, false
		}
		var schema struct {
			Type string `json:"type"`
		}
		_ = jsonv2.Unmarshal(tool.OutputSchema, &schema, verbatim)
		if tool.OutputSchema != nil && schema.Type != "object" {
			tool.OutputSchema, changed = nil, true
		}
		_ = jsonv2.MarshalEncode(out, tool)
	}
	_ = out.WriteToken(jsontext.EndArray)
	return kept.Bytes(), changed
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
