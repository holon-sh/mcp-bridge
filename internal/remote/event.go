package remote

import (
	"bufio"
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"iter"
	"mime"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// Events yields the JSON-RPC message in the data of each message [event] in
// the event stream r, its data fields joined by newlines. An event whose data
// does not decode yields an error and iteration continues; an event larger than
// maxBytes or a failed read ends it.
//
// [event]: https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation
func Events(r io.Reader, maxBytes int) iter.Seq2[jsonrpc.Message, error] {
	return func(yield func(jsonrpc.Message, error) bool) {
		lines := bufio.NewScanner(r)
		lines.Buffer(nil, maxBytes)
		var data []byte
		event := ""
		for {
			more := lines.Scan()
			line := lines.Bytes()
			if !more || len(line) == 0 {
				if data = bytes.TrimSuffix(data, []byte("\n")); len(data) > 0 && (event == "" || event == "message") {
					if !yield(DecodeMessage(data)) {
						return
					}
				}
				if !more {
					if err := lines.Err(); err != nil {
						yield(nil, err)
					}
					return
				}
				data, event = nil, ""
				continue
			}
			field, value, _ := bytes.Cut(line, []byte(":"))
			value = bytes.TrimPrefix(value, []byte(" "))
			switch string(field) {
			case "event":
				event = string(value)
			case "data":
				if len(data)+len(value)+1 > maxBytes {
					yield(nil, errors.New("MCP event limit exceeded"))
					return
				}
				data = append(append(data, value...), '\n')
			}
		}
	}
}

// Messages yields the JSON-RPC messages in the body of an HTTP answer with
// header: those of its [Events], or its one message of at most maxBytes.
func Messages(header http.Header, body io.Reader, maxBytes int) iter.Seq2[jsonrpc.Message, error] {
	if IsEventStream(header) {
		return Events(body, maxBytes)
	}
	return func(yield func(jsonrpc.Message, error) bool) {
		data, err := io.ReadAll(http.MaxBytesReader(nil, io.NopCloser(body), int64(maxBytes)))
		if err != nil {
			yield(nil, err)
			return
		}
		yield(DecodeMessage(data))
	}
}

// Reply is the first JSON-RPC response of the [Messages].
func Reply(header http.Header, body io.Reader, maxBytes int) *jsonrpc.Response {
	for message := range Messages(header, body, maxBytes) {
		if reply, ok := message.(*jsonrpc.Response); ok {
			return reply
		}
	}
	return nil
}

func IsEventStream(header http.Header) bool {
	media, _, _ := mime.ParseMediaType(header.Get("Content-Type"))
	return media == "text/event-stream"
}

// DecodeMessage decodes a message as [jsonrpc.DecodeMessage] does, which would
// decode any value as the ID and take up to 80 times its size.
func DecodeMessage(data []byte) (jsonrpc.Message, error) {
	var message struct {
		ID scalar `json:"id"`
	}
	in := jsontext.NewDecoder(bytes.NewBuffer(data), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if err := json.UnmarshalDecode(in, &message); err != nil {
		return nil, err
	}
	return jsonrpc.DecodeMessage(data)
}

type scalar struct{}

func (scalar) UnmarshalJSONFrom(in *jsontext.Decoder) error {
	if kind := in.PeekKind(); kind == '{' || kind == '[' {
		return errors.New("the ID of a JSON-RPC message must be a string or a number")
	}
	return in.SkipValue()
}
