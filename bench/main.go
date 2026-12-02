//go:build unix

// Command bench measures how long an MCP tool call takes through a bridge between stdio and Streamable HTTP. It
// starts the echo server on Streamable HTTP, starts the bridge, calls the echo tool through it from one caller and
// then from many, and prints the bridge's name, the median milliseconds of a call from one caller, the calls per
// second from many, and how many calls failed. bench/run.sh runs it for mcp-bridge and for other bridges.
package main

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	name          = flag.String("name", "", "the bridge's name in the output")
	command       = flag.String("cmd", "", "the shell command that starts the bridge; it starts the stdio echo server with $BENCH_SERVER, or reaches the HTTP one at $BENCH_REMOTE. Empty calls the echo server without a bridge")
	address       = flag.String("url", "stdio", "where to call: the bridge's Streamable HTTP endpoint, stdio, or $BENCH_REMOTE")
	echo          = flag.String("echo", "", "the echo server's binary")
	current       = flag.Bool("current", false, "speak MCP 2026-07-28, not 2025-06-18, and have the echo server on Streamable HTTP serve it too")
	currentRemote = flag.Bool("current-remote", false, "have the echo server on Streamable HTTP serve MCP 2026-07-28 alone")
	callers       = flag.Int("callers", 32, "concurrent callers")
	length        = flag.Duration("for", 5*time.Second, "how long the concurrent callers call")
	output        = flag.String("log", os.DevNull, "where the bridge's and the echo server's own output goes")
)

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func run() error {
	logged, err := os.Create(*output)
	if err != nil {
		return err
	}
	defer logged.Close()
	remote := exec.Command(*echo, "-listen", "127.0.0.1:0",
		"-stateless="+strconv.FormatBool(*current), "-current="+strconv.FormatBool(*currentRemote))
	remote.Stderr = logged
	endpoint, _ := remote.StdoutPipe()
	if err := remote.Start(); err != nil {
		return err
	}
	defer remote.Process.Kill()
	line, err := bufio.NewReader(endpoint).ReadString('\n')
	if err != nil {
		return fmt.Errorf("the echo server did not listen: %w", err)
	}
	os.Setenv("BENCH_REMOTE", strings.TrimSpace(line))
	os.Setenv("BENCH_SERVER", *echo)
	*address = os.ExpandEnv(*address)

	c := &client{}
	bridge := exec.Command("sh", "-c", cmp.Or(*command, `exec "$BENCH_SERVER"`))
	bridge.Stdout, bridge.Stderr = logged, logged
	bridge.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if *address == "stdio" {
		bridge.Stdout = nil
		c.stdin, _ = bridge.StdinPipe()
		stdout, _ := bridge.StdoutPipe()
		go c.read(stdout)
	}
	exited := make(chan struct{})
	if *command != "" || *address == "stdio" {
		if err := bridge.Start(); err != nil {
			return err
		}
		defer syscall.Kill(-bridge.Process.Pid, syscall.SIGKILL)
		go func() { bridge.Wait(); close(exited) }()
	}

	if err := c.greet(exited); err != nil {
		return err
	}
	call := map[string]any{"name": "echo", "arguments": map[string]string{"text": "hello"}}
	if err := c.call(call); err != nil {
		return err
	}

	var alone []time.Duration
	for range 1000 {
		start := time.Now()
		if err := c.call(call); err != nil {
			return err
		}
		alone = append(alone, time.Since(start))
	}
	slices.Sort(alone)

	var done, failed atomic.Int64
	var first sync.Once
	deadline := time.Now().Add(*length)
	var group sync.WaitGroup
	for range *callers {
		group.Go(func() {
			for time.Now().Before(deadline) {
				if err := c.call(call); err != nil {
					failed.Add(1)
					first.Do(func() { fmt.Fprintf(os.Stderr, "bench: %s: %v\n", *name, err) })
				} else {
					done.Add(1)
				}
			}
		})
	}
	group.Wait()
	fmt.Printf("%s\t%.3f\t%.0f\t%d\n", *name, float64(alone[len(alone)/2].Microseconds())/1000, float64(done.Load())/length.Seconds(), failed.Load())
	return nil
}

// client speaks MCP to the bridge over Streamable HTTP, or over stdio when stdin is set.
type client struct {
	stdin   io.Writer
	writing sync.Mutex
	waiting sync.Map // the channel each request's response arrives on, by the request's id
	session string
	ids     atomic.Int64
}

var streamable = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256}, Timeout: 30 * time.Second}

// greet retries the first exchange until the bridge answers it, and checks the bridge lists the echo tool. MCP
// 2026-07-28 has no exchange of its own before a call.
func (c *client) greet(exited <-chan struct{}) error {
	for {
		err := c.initialize()
		if err == nil {
			break
		}
		select {
		case <-exited:
			return fmt.Errorf("the bridge exited: %w", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	result, err := c.request("tools/list", map[string]any{})
	if err != nil {
		return err
	}
	var listed struct{ Tools []struct{ Name string } }
	json.Unmarshal(result, &listed)
	if !slices.ContainsFunc(listed.Tools, func(tool struct{ Name string }) bool { return tool.Name == "echo" }) {
		return fmt.Errorf("%s lists no echo tool: %s", *name, result)
	}
	return nil
}

func (c *client) initialize() error {
	if *current {
		_, err := c.request("tools/list", map[string]any{})
		return err
	}
	_, err := c.request("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{},
		"clientInfo": map[string]string{"name": "bench", "version": "1"}})
	if err == nil {
		err = c.post(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	}
	return err
}

// call fails for a tool error as for a protocol error: a refused call is not a call the bridge forwarded.
func (c *client) call(params map[string]any) error {
	raw, err := c.request("tools/call", params)
	var result struct {
		IsError bool
		Content []struct{ Text string }
	}
	if json.Unmarshal(raw, &result); err == nil && (result.IsError || len(result.Content) != 1 || result.Content[0].Text != "hello") {
		err = fmt.Errorf("unexpected result: %.200s", raw)
	}
	return err
}

func (c *client) request(method string, params map[string]any) (json.RawMessage, error) {
	id := strconv.FormatInt(c.ids.Add(1), 10)
	if *current {
		params = maps.Clone(params)
		params["_meta"] = map[string]any{
			"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
			"io.modelcontextprotocol/clientInfo":         map[string]string{"name": "bench", "version": "1"},
			"io.modelcontextprotocol/clientCapabilities": map[string]any{},
		}
	}
	arrived := make(chan []byte, 1)
	c.waiting.Store(id, arrived)
	defer c.waiting.Delete(id)
	if err := c.post(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": method, "params": params}); err != nil {
		return nil, err
	}
	var response struct {
		Result json.RawMessage
		Error  json.RawMessage
	}
	select {
	case raw := <-arrived:
		if err := json.Unmarshal(raw, &response); err != nil {
			return nil, err
		}
	case <-time.After(30 * time.Second):
		return nil, errors.New("no response to " + method)
	}
	if response.Error != nil {
		return nil, fmt.Errorf("%s: %s", method, response.Error)
	}
	return response.Result, nil
}

// post sends message, and over HTTP delivers what the bridge answers on the same exchange.
func (c *client) post(message map[string]any) error {
	encoded, _ := json.Marshal(message)
	if c.stdin != nil {
		c.writing.Lock()
		defer c.writing.Unlock()
		_, err := c.stdin.Write(append(encoded, '\n'))
		return err
	}
	request, _ := http.NewRequest("POST", *address, bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	request.Header.Set("Mcp-Protocol-Version", "2025-06-18")
	if *current {
		request.Header.Set("Mcp-Protocol-Version", "2026-07-28")
		request.Header.Set("Mcp-Method", message["method"].(string))
		if name, ok := message["params"].(map[string]any)["name"].(string); ok {
			request.Header.Set("Mcp-Name", name)
		}
	}
	if c.session != "" {
		request.Header.Set("Mcp-Session-Id", c.session)
	}
	answer, err := streamable.Do(request)
	if err != nil {
		return err
	}
	defer answer.Body.Close()
	if c.session == "" {
		c.session = answer.Header.Get("Mcp-Session-Id")
	}
	if answer.StatusCode >= 300 {
		text, _ := io.ReadAll(answer.Body)
		return fmt.Errorf("HTTP %d: %.200s", answer.StatusCode, text)
	}
	c.read(answer.Body)
	return nil
}

// read delivers each response among the bridge's messages, one a line or one an event, to the request that waits
// for it.
func (c *client) read(messages io.Reader) {
	lines := bufio.NewScanner(messages)
	lines.Buffer(nil, 1<<30)
	for lines.Scan() {
		line := bytes.TrimPrefix(lines.Bytes(), []byte("data:"))
		var message struct{ ID json.RawMessage }
		if json.Unmarshal(line, &message) == nil {
			if arrived, found := c.waiting.Load(string(message.ID)); found {
				arrived.(chan []byte) <- bytes.Clone(line)
			}
		}
	}
}
