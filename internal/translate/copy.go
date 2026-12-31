package translate

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"strings"
	"sync"
)

// ErrTooLarge reports that a value which has to be kept to translate an answer is over the limit.
var ErrTooLarge = errors.New("a value in the MCP answer is too large to translate")

var (
	errSyntax = errors.New("not a JSON-RPC message")
	errFound  = errors.New("found the response")
)

const space = " \t\r\n"

// copier copies JSON-RPC messages from in to out while it reads them. Only what hold copies stays in memory. After a
// failure it does nothing.
type copier struct {
	in     *bufio.Reader
	out    io.Writer
	events bool // each message is the data of a server-sent event
	only   bool // what surrounds the messages is left out
	limit  int
	err    error
	cut    bool // in ended inside a message
}

func (c *copier) fail(err error) { c.err = cmp.Or(c.err, err) }

func (c *copier) window(n int) []byte {
	if c.err != nil {
		return nil
	}
	text, err := c.in.Peek(n)
	c.fail(err)
	return text
}

func (c *copier) first() byte {
	if next := c.window(1); c.err == nil {
		return next[0]
	}
	return 0
}

// peek returns the next byte of the message, or 0. The data of an event can have several lines, with other fields
// between them.
func (c *copier) peek() byte {
	for {
		b := c.first()
		if !c.events || b != '\n' && b != '\r' {
			return b
		}
		if c.drop(1); b == '\r' {
			continue
		}
		if b := c.first(); b == '\n' || b == '\r' {
			c.fail(errSyntax)
			return 0
		}
		if c.field() {
			c.drop(len("data:"))
			continue
		}
		c.divert(io.Discard, c.line)
		_ = c.in.UnreadByte()
	}
}

// field reports whether the next line is a data field, and reads no more of it than it has to.
func (c *copier) field() bool {
	for n := 1; n <= len("data:"); n++ {
		if string(c.window(n)) != "data:"[:n] {
			return false
		}
	}
	return true
}

func (c *copier) line() {
	for {
		text, err := c.in.ReadSlice('\n')
		c.write(text)
		if !errors.Is(err, bufio.ErrBufferFull) {
			c.fail(err)
			return
		}
	}
}

func (c *copier) skip() byte {
	for {
		b := c.peek()
		if c.err != nil || strings.IndexByte(space, b) < 0 {
			return b
		}
		c.drop(1)
	}
}

func (c *copier) drop(n int) { _, _ = c.in.Discard(n) }

func (c *copier) write(text []byte) {
	if c.err == nil {
		_, c.err = c.out.Write(text)
	}
}

func (c *copier) copy(n int) {
	c.write(c.window(n))
	c.drop(n)
}

// until copies up to the next byte in ends, which it returns.
func (c *copier) until(ends string) byte {
	for {
		b := c.peek()
		if c.err != nil || strings.IndexByte(ends, b) >= 0 {
			return b
		}
		rest, _ := c.in.Peek(c.in.Buffered())
		n := bytes.IndexAny(rest[1:], ends+"\r\n")
		if n < 0 {
			n = len(rest) - 1
		}
		c.copy(1 + n)
	}
}

func (c *copier) text() {
	for c.copy(1); c.until(`"\`) == '\\'; {
		c.copy(2)
	}
	c.copy(1)
}

func (c *copier) value() {
	switch c.skip() {
	case '"':
		c.text()
	case '{', '[':
		c.copy(1)
		c.rest()
	default:
		c.until(",]}" + space)
	}
}

// rest copies the rest of an object or a list.
func (c *copier) rest() {
	quoted, escaped := false, false
	for depth := 1; depth > 0; {
		if c.peek(); c.err != nil {
			return
		}
		text, _ := c.in.Peek(c.in.Buffered())
		n := 0
		for ; n < len(text) && depth > 0 && !(c.events && (text[n] == '\n' || text[n] == '\r')); n++ {
			switch b := text[n]; {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = quoted
			case b == '"':
				quoted = !quoted
			case quoted:
			case b == '{' || b == '[':
				depth++
			case b == '}' || b == ']':
				depth--
			}
		}
		c.copy(n)
	}
}

// hold returns what copy copies, unless that is over the limit.
func (c *copier) hold(copy func()) (text []byte, over bool) {
	kept := &held{limit: c.limit}
	c.divert(kept, copy)
	return kept.text, kept.limit < 0
}

func (c *copier) divert(to io.Writer, copy func()) {
	out := c.out
	c.out = to
	copy()
	c.out = out
}

func (c *copier) keep(copy func()) []byte {
	text, over := c.hold(copy)
	if over {
		c.fail(ErrTooLarge)
	}
	return text
}

type held struct {
	text  []byte
	limit int
}

func (h *held) Write(p []byte) (int, error) {
	if h.limit = max(h.limit-len(p), -1); h.limit >= 0 {
		h.text = append(h.text, p...)
	}
	return len(p), nil
}

// object copies an object whose members are left out unless put copies their key.
type object struct {
	*copier
	begun bool
}

// members yields the key of each member, with its quotes, at the member's value.
func (o *object) members(yield func(string) bool) {
	for o.drop(1); ; {
		switch o.skip() {
		case ',':
			o.drop(1)
			continue
		case '}':
			o.drop(1)
			return
		case '"':
		default:
			o.fail(errSyntax)
			return
		}
		key := string(o.keep(o.text))
		if strings.Contains(key, `\`) {
			var name string
			_ = json.Unmarshal([]byte(key), &name)
			plain, _ := json.Marshal(name)
			key = string(plain)
		}
		if o.skip() != ':' {
			o.fail(errSyntax)
			return
		}
		o.drop(1)
		if o.skip(); o.err != nil || !yield(key) {
			return
		}
	}
}

func (o *object) put(key string) {
	separator := ","
	if !o.begun {
		o.begun, separator = true, "{"
	}
	o.write([]byte(separator + key + ":"))
}

func (o *object) close() {
	if !o.begun {
		o.write([]byte("{"))
	}
	o.write([]byte("}"))
}

// message copies a message, and the result in it with result.
func (c *copier) message(result func(*copier)) {
	message := object{copier: c}
	for key := range message.members {
		message.put(key)
		if key == `"result"` && c.skip() == '{' {
			result(c)
		} else {
			c.value()
		}
	}
	message.close()
}

// run copies in, and each message in it with message.
func (c *copier) run(message func(*copier)) error {
	out := c.out
	begin := func() {
		for b := c.first(); b == ' ' || b == '\t' || !c.events && (b == '\n' || b == '\r'); b = c.first() {
			c.copy(1)
		}
		if c.first() != '{' {
			return
		}
		c.divert(out, func() { message(c) })
		if errors.Is(c.err, errSyntax) {
			c.err = nil
		}
		c.cut = errors.Is(c.err, io.EOF)
	}
	if c.only {
		c.out = io.Discard
	}
	if !c.events {
		begin()
		c.until("")
	}
	for c.err == nil {
		if c.field() {
			c.copy(len("data:"))
			begin()
		}
		c.line()
	}
	if errors.Is(c.err, io.EOF) || errors.Is(c.err, errFound) {
		return nil
	}
	return c.err
}

// Writer copies the messages written to it as a copier does. What Write can copy it has copied when it returns.
type Writer struct {
	input []byte
	ended bool
	next  func() (error, bool)
	stop  func()
	err   error
}

func newWriter(out io.Writer, c *copier, message func(*copier)) *Writer {
	w := &Writer{}
	w.next, w.stop = iter.Pull(func(yield func(error) bool) {
		buffered := bufio.NewWriter(out)
		c.out = buffered
		c.in = bufio.NewReader(readerFunc(func(p []byte) (int, error) {
			for len(w.input) == 0 {
				if w.ended || buffered.Flush() != nil || !yield(nil) {
					return 0, io.EOF
				}
			}
			n := copy(p, w.input)
			w.input = w.input[n:]
			return n, nil
		}))
		err := cmp.Or(c.run(message), buffered.Flush(), io.EOF)
		if c.cut && errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		yield(err)
	})
	return w
}

func (w *Writer) Write(p []byte) (int, error) {
	if w.input = p; w.err == nil {
		w.err, _ = w.next()
	}
	w.input = nil
	return len(p), w.err
}

// Close writes what is left of a message that did not end. It has to be called.
func (w *Writer) Close() error {
	defer w.stop()
	w.ended = true
	if _, err := w.Write(nil); !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

type reader struct {
	io.ReadCloser
	mu     sync.Mutex
	copied bytes.Buffer
	writer *Writer
	err    error
}

func newReader(body io.ReadCloser, c *copier, message func(*copier)) io.ReadCloser {
	r := &reader{ReadCloser: body}
	r.writer = newWriter(&r.copied, c, message)
	return r
}

func (r *reader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(p) != 0 && r.copied.Len() == 0 && r.err == nil {
		n, err := r.ReadCloser.Read(p[:min(len(p), 32<<10)])
		if _, r.err = r.writer.Write(p[:n]); err != nil {
			r.err = cmp.Or(r.writer.Close(), err)
		}
	}
	if r.copied.Len() == 0 {
		return 0, r.err
	}
	return r.copied.Read(p)
}

func (r *reader) Close() error {
	err := r.ReadCloser.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writer.stop()
	return err
}

// ErrorCode reads answer up to its response, and returns the code of the error in it, or 0.
func ErrorCode(answer io.Reader, events bool, limit int) (code int64, err error) {
	c := &copier{in: bufio.NewReader(answer), out: io.Discard, events: events, limit: limit}
	err = c.run(func(c *copier) {
		message := object{copier: c}
		for key := range message.members {
			switch {
			case key == `"error"` && c.skip() == '{':
				failure := object{copier: c}
				for key := range failure.members {
					if key == `"code"` {
						_ = json.Unmarshal(c.keep(c.value), &code)
					} else {
						c.value()
					}
				}
				c.fail(errFound)
			case key == `"result"` && c.skip() != 'n':
				c.fail(errFound)
			default:
				c.value()
			}
		}
	})
	return code, err
}
