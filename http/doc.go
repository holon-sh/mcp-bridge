// Package mcphttp makes stdio MCP servers available over Streamable HTTP and
// legacy SSE. [Start] returns an HTTP handler that accepts supported protocol
// versions automatically or restricts clients to the version selected in [Options].
// [WithLegacyClients] serves 2025 clients from a handler for the current version,
// and [WithSearch] serves a handler's tools as search, describe and call.
package mcphttp
