// Command echo is the MCP server bench puts behind each bridge. It serves one tool, echo, which answers with the text
// it is given: over stdio, or with -listen over Streamable HTTP at /mcp, printing that endpoint once it listens. Over
// Streamable HTTP the SDK serves MCP 2026-07-28 only on its stateless handler, which -stateless and -current choose.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	listen := flag.String("listen", "", "serve Streamable HTTP on this address instead of stdio")
	stateless := flag.Bool("stateless", false, "serve each HTTP request on its own session, and MCP 2026-07-28 as well as the 2025 versions")
	current := flag.Bool("current", false, "serve MCP 2026-07-28 alone, statelessly")
	flag.Parse()
	var options *mcp.ServerOptions
	var handling *mcp.StreamableHTTPOptions
	if *current {
		options = &mcp.ServerOptions{SupportedProtocolVersions: []string{"2026-07-28"}}
	}
	if *stateless || *current {
		handling = &mcp.StreamableHTTPOptions{Stateless: true}
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "echo", Version: "1"}, options)
	mcp.AddTool(server, &mcp.Tool{Name: "echo", Description: "Answers with the text it is given"},
		func(_ context.Context, _ *mcp.CallToolRequest, input struct {
			Text string `json:"text"`
		}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: input.Text}}}, nil, nil
		})
	if *listen == "" {
		if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
			log.Fatal(err)
		}
		return
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("http://%s/mcp\n", listener.Addr())
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, handling))
	log.Fatal(http.Serve(listener, mux))
}
