// Copyright 2024 Joshua J Baker. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//
// https://github.com/tidwall/gjson

package gjson

import (
	"fmt"
	"io"
	"strconv"
)

// StreamErrorKind identifies the class of a StreamError.
type StreamErrorKind int

const (
	// StreamErrTruncated indicates that the input ended before the JSON
	// document (or the matched value) was complete.
	StreamErrTruncated StreamErrorKind = iota + 1
	// StreamErrSyntax indicates that the input is not valid JSON.
	StreamErrSyntax
	// StreamErrExtraData indicates that bytes follow the single root value.
	StreamErrExtraData
	// StreamErrDepthLimit indicates that the nesting depth exceeded the
	// configured maximum.
	StreamErrDepthLimit
	// StreamErrValueLimit indicates that the matched value buffer exceeded
	// the configured maximum size.
	StreamErrValueLimit
	// StreamErrKeyLimit indicates that an object key buffer exceeded the
	// configured maximum size.
	StreamErrKeyLimit
	// StreamErrPath indicates that the path uses a feature that the
	// incremental queryer does not support.
	StreamErrPath
)

// String returns a short description of the error kind.
func (k StreamErrorKind) String() string {
	switch k {
	case StreamErrTruncated:
		return "truncated JSON stream"
	case StreamErrSyntax:
		return "invalid JSON syntax"
	case StreamErrExtraData:
		return "extra data after root JSON value"
	case StreamErrDepthLimit:
		return "JSON nesting depth limit exceeded"
	case StreamErrValueLimit:
		return "matched value exceeds buffer limit"
	case StreamErrKeyLimit:
		return "object key exceeds buffer limit"
	case StreamErrPath:
		return "unsupported stream path"
	default:
		return "stream error"
	}
}

// StreamError describes a problem encountered while feeding or finishing a
// StreamQuery. Offset is the global byte offset at which the problem was
// detected; it is -1 when no stream offset applies (for example a bad path).
type StreamError struct {
	// Kind is the error class.
	Kind StreamErrorKind
	// Offset is the global byte offset of the offending byte, or -1.
	Offset int
	// Detail is a human readable explanation.
	Detail string
}

// Error implements the error interface.
func (e *StreamError) Error() string {
	if e == nil {
		return "gjson: stream error"
	}
	if e.Offset >= 0 {
		return fmt.Sprintf("gjson: %s at byte %d: %s", e.Kind, e.Offset, e.Detail)
	}
	return fmt.Sprintf("gjson: %s: %s", e.Kind, e.Detail)
}

// Is allows errors.Is to match the exported StreamErr* sentinel prototypes
// by Kind.
func (e *StreamError) Is(target error) bool {
	te, ok := target.(*StreamError)
	return ok && te.Kind == e.Kind
}

// Sentinel errors that can be used with errors.Is.
var (
	ErrStreamTruncated  = &StreamError{Kind: StreamErrTruncated, Offset: -1}
	ErrStreamSyntax     = &StreamError{Kind: StreamErrSyntax, Offset: -1}
	ErrStreamExtraData  = &StreamError{Kind: StreamErrExtraData, Offset: -1}
	ErrStreamDepthLimit = &StreamError{Kind: StreamErrDepthLimit, Offset: -1}
	ErrStreamValueLimit = &StreamError{Kind: StreamErrValueLimit, Offset: -1}
	ErrStreamKeyLimit   = &StreamError{Kind: StreamErrKeyLimit, Offset: -1}
	ErrStreamPath       = &StreamError{Kind: StreamErrPath, Offset: -1}
)

// Default limits for StreamQuery. The limits bound the amount of memory the
// queryer may spend on structural state and on the single matched value;
// ignored subtrees are scanned without being buffered.
const (
	// DefaultStreamMaxDepth is the maximum number of nested JSON containers
	// that the queryer will track.
	DefaultStreamMaxDepth = 10000
	// DefaultStreamMaxValueBytes is the maximum raw size of the matched
	// value that the queryer will buffer.
	DefaultStreamMaxValueBytes = 64 << 20 // 64 MiB
	// DefaultStreamMaxKeyBytes is the maximum raw size of an object key that
	// is compared against the path.
	DefaultStreamMaxKeyBytes = 1 << 20 // 1 MiB
)

// StreamOption configures a StreamQuery.
type StreamOption func(*streamConfig)

type streamConfig struct {
	maxDepth      int
	maxValueBytes int
	maxKeyBytes   int
}

func defaultStreamConfig() streamConfig {
	return streamConfig{
		maxDepth:      DefaultStreamMaxDepth,
		maxValueBytes: DefaultStreamMaxValueBytes,
		maxKeyBytes:   DefaultStreamMaxKeyBytes,
	}
}

// WithStreamMaxDepth sets the maximum nesting depth of JSON containers.
// A value <= 0 keeps the default.
func WithStreamMaxDepth(depth int) StreamOption {
	return func(c *streamConfig) {
		if depth > 0 {
			c.maxDepth = depth
		}
	}
}

// WithStreamMaxValueBytes sets the maximum number of raw bytes buffered for
// the matched value. A value <= 0 keeps the default.
func WithStreamMaxValueBytes(n int) StreamOption {
	return func(c *streamConfig) {
		if n > 0 {
			c.maxValueBytes = n
		}
	}
}

// WithStreamMaxKeyBytes sets the maximum number of raw bytes buffered for a
// compared object key. A value <= 0 keeps the default.
func WithStreamMaxKeyBytes(n int) StreamOption {
	return func(c *streamConfig) {
		if n > 0 {
			c.maxKeyBytes = n
		}
	}
}

// streamComp is one dot-separated path component. Text is the component as
// produced by parseObjectPath: gjson path escapes have been stripped, so it
// is compared against an unescaped JSON object key. When the enclosing JSON
// container is an array, Text is interpreted as a decimal index using
// parseUint, exactly like parseArrayPath.
type streamComp struct {
	text string
}

// StreamQuery is a reusable incremental path queryer.
//
// A StreamQuery consumes a JSON document as an arbitrary sequence of byte
// chunks through Write (it implements io.Writer) and returns the final
// Result from Finish. The path supports plain object keys, path-escaped keys
// (for example "a\\.b" for the key "a.b") and decimal array indices, using
// the same matching and decoding rules as Get for those path forms.
//
// The queryer never buffers the whole document: ignored subtrees are scanned
// byte by byte with only nesting and string-escape state. The only buffered
// payload is the single matched value, bounded by WithStreamMaxValueBytes.
//
// A matched value is only committed once its complete raw token has been
// read; Finish returns the result exactly once. Call Reset to reuse the
// queryer for another document with the same path. StreamQuery is not safe
// for concurrent use.
//
// Example:
//
//	q := gjson.NewStreamQuery("users.0.name")
//	q.Write(chunk1)
//	q.Write(chunk2)
//	res, err := q.Finish()
//	if err != nil {
//	    log.Fatal(err)
//	}
//	fmt.Println(res.String())
type StreamQuery struct {
	path  string
	comps []streamComp
	cfg   streamConfig

	// pos is the global byte offset of the next byte to process.
	pos int

	// state is the current parser phase.
	state streamState

	// frames is the stack of open JSON containers. Each frame is a small
	// fixed-size state record; containers inside ignored subtrees are pushed
	// and popped without buffering their bytes.
	frames []*streamFrame

	// scan is the shared string escape scanner.
	scan stringScan

	// num validates an in-progress number token.
	num numScan

	// literal state for true/false/null tokens.
	litWord string
	litPos  int

	// rootScalar is set while a sole top-level scalar value is being read.
	rootScalar bool

	// Target capture state. The target is the terminal path component's
	// value; its raw bytes are accumulated in capBuf until the token ends.
	capFirst bool // the next captured byte is the value's first token byte
	capType  Type
	capStart int
	capBuf   []byte
	capClose []byte // expected closing brackets for a captured container
	capInStr bool

	// result is the committed match, if any.
	result    Result
	committed bool

	// err is the first fatal stream error.
	err *StreamError
	// pathErr is set when the path cannot be compiled for streaming.
	pathErr *StreamError
	// finished guards Finish idempotency.
	finished bool
}

// Stream is an alias for StreamQuery.
type Stream = StreamQuery

var _ io.Writer = (*StreamQuery)(nil)

type streamState uint8

const (
	stRootWS  streamState = iota // before the root value
	stObjKey                     // object: expecting a key string or '}'
	stKeyStr                     // inside an object key string
	stColon                      // after a key: expecting ':'
	stValue                      // expecting a value start (object value or array element)
	stStr                        // inside a non-target string value
	stNum                        // inside a number value
	stLit                        // inside a true/false/null value
	stAfter                      // after a value: expecting ',' or the container close
	stCapture                    // capturing the matched terminal value
	stEnd                        // root value closed; only trailing whitespace allowed
)

type streamFrame struct {
	kind  byte // '{' or '['
	route int  // index of the path component matched inside this frame; -1 for a validation-only frame

	// canClose is true while the container is at its first position (right
	// after the opening bracket), where a closing bracket denotes an empty
	// container. It is cleared after a comma so trailing commas are rejected.
	canClose bool

	// elem is the zero-based ordinal of the current/next array element.
	elem int

	// keyBuf accumulates the raw key content of a compared object key. It is
	// nil for validation-only object frames and after the key is finalized.
	keyBuf []byte

	// keyEsc is true when the current/finalized key raw content contains a
	// backslash escape, matching the kesc flag in parseObject.
	keyEsc bool

	// keyMatch records whether the most recently finalized key matched the
	// frame's route component.
	keyMatch bool
}

// NewStreamQuery creates a reusable incremental path queryer for path.
// The path uses the gjson dot syntax restricted to plain keys, path-escaped
// keys and decimal array indices. Wildcards ('*', '?'), the '#' array
// operator, pipe chaining, modifiers and subselectors are not supported by
// the incremental queryer; such paths produce a StreamErrPath from Write or
// Finish.
func NewStreamQuery(path string, opts ...StreamOption) *StreamQuery {
	q := &StreamQuery{
		path:  path,
		cfg:   defaultStreamConfig(),
		state: stRootWS,
	}
	for _, opt := range opts {
		opt(&q.cfg)
	}
	comps, perr := compileStreamPath(path)
	if perr != nil {
		q.pathErr = perr
	} else {
		q.comps = comps
	}
	return q
}

// NewStream is an alias for NewStreamQuery.
func NewStream(path string, opts ...StreamOption) *StreamQuery {
	return NewStreamQuery(path, opts...)
}

// Write feeds the next chunk of the JSON document. It implements io.Writer.
// The chunk may split any token, including a UTF-8 sequence or a \u escape;
// state is retained between calls. Write processes the chunk synchronously
// and never retains p after it returns.
func (q *StreamQuery) Write(p []byte) (int, error) {
	if q.pathErr != nil {
		return 0, q.pathErr
	}
	if q.err != nil {
		return 0, q.err
	}
	if q.finished {
		err := &StreamError{Kind: StreamErrSyntax, Offset: q.pos,
			Detail: "Write called after Finish"}
		q.err = err
		return 0, err
	}
	for i := 0; i < len(p); i++ {
		q.onByte(p[i], q.pos)
		q.pos++
		if q.err != nil {
			return i + 1, q.err
		}
	}
	return len(p), nil
}

// Finish signals the end of the document and returns the final Result.
//
// For a complete valid document whose path matched, the returned Result is
// equal to Get(document, path) (and GetBytes) for the supported path forms,
// including Type, Raw, Str, Num and the global byte Offset in Index. A
// complete valid document without a match returns the zero Result with a nil
// error, matching Get. Truncation, illegal syntax, extra root data and limit
// violations return a *StreamError. Finish is idempotent: repeated calls
// return the same result and error.
func (q *StreamQuery) Finish() (Result, error) {
	if q.finished {
		if q.err != nil {
			return q.result, q.err
		}
		return q.result, nil
	}
	q.finished = true
	if q.pathErr != nil {
		return Result{}, q.pathErr
	}
	if q.err != nil {
		return Result{}, q.err
	}
	switch q.state {
	case stEnd:
		// The root value (container or scalar) closed and only trailing
		// whitespace was seen.
	case stNum:
		if !(q.rootScalar && len(q.frames) == 0 && q.num.complete()) {
			q.fail(StreamErrTruncated, q.pos, "document ended inside a number or an open container")
		}
	case stLit:
		if !(q.rootScalar && len(q.frames) == 0 && q.litPos == len(q.litWord)) {
			q.fail(StreamErrTruncated, q.pos, "document ended inside a literal or an open container")
		}
	case stRootWS:
		q.fail(StreamErrTruncated, q.pos, "empty JSON document")
	default:
		q.fail(StreamErrTruncated, q.pos, "document ended before the JSON root value was closed")
	}
	if q.err != nil {
		return Result{}, q.err
	}
	if q.committed {
		return q.result, nil
	}
	return Result{}, nil
}

// Reset clears all parser state so that the queryer can process a new
// document using the same path and options. Any error from the previous
// document is cleared as well.
func (q *StreamQuery) Reset() {
	q.pos = 0
	q.state = stRootWS
	q.frames = nil
	q.scan = stringScan{}
	q.num = numScan{}
	q.litWord = ""
	q.litPos = 0
	q.rootScalar = false
	q.capFirst = false
	q.capType = 0
	q.capStart = 0
	q.capBuf = nil
	q.capClose = nil
	q.capInStr = false
	q.result = Result{}
	q.committed = false
	q.err = nil
	q.finished = false
}

// StreamGet feeds data to a fresh StreamQuery and calls Finish. It is the
// one-shot convenience counterpart of GetBytes for the supported path set;
// unlike Get it reports truncation, syntax and trailing-data problems.
func StreamGet(data []byte, path string, opts ...StreamOption) (Result, error) {
	q := NewStreamQuery(path, opts...)
	if _, err := q.Write(data); err != nil {
		return Result{}, err
	}
	return q.Finish()
}

// StreamGetReader reads from r in fixed-size chunks and queries path with a
// fresh StreamQuery.
func StreamGetReader(r io.Reader, path string, opts ...StreamOption) (Result, error) {
	q := NewStreamQuery(path, opts...)
	buf := make([]byte, 32<<10)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			if _, werr := q.Write(buf[:n]); werr != nil {
				return Result{}, werr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return Result{}, rerr
		}
	}
	return q.Finish()
}

// fail records a fatal stream error.
func (q *StreamQuery) fail(kind StreamErrorKind, off int, detail string, args ...any) {
	if q.err != nil {
		return
	}
	if len(args) > 0 {
		detail = fmt.Sprintf(detail, args...)
	}
	q.err = &StreamError{Kind: kind, Offset: off, Detail: detail}
}

func isStreamWS(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func isHexByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isStreamDelim(b byte) bool {
	return isStreamWS(b) || b == ',' || b == ']' || b == '}'
}

func (q *StreamQuery) top() *streamFrame {
	if len(q.frames) == 0 {
		return nil
	}
	return q.frames[len(q.frames)-1]
}

// pushFrame opens a container frame. Returns false (and records an error) when
// the depth limit is exceeded.
func (q *StreamQuery) pushFrame(kind byte, route int, off int) bool {
	if len(q.frames) >= q.cfg.maxDepth {
		q.fail(StreamErrDepthLimit, off, "maximum nesting depth %d exceeded", q.cfg.maxDepth)
		return false
	}
	q.frames = append(q.frames, &streamFrame{
		kind:     kind,
		route:    route,
		canClose: true,
	})
	return true
}

// popFrame closes the top container and moves the parser to the parent's
// after-value state, or to stEnd when the root container closed.
func (q *StreamQuery) popFrame() {
	q.frames = q.frames[:len(q.frames)-1]
	if len(q.frames) == 0 {
		q.state = stEnd
	} else {
		q.state = stAfter
	}
}

// appendKeyByte accumulates a raw object-key content byte, enforcing the key
// buffer limit.
func (q *StreamQuery) appendKeyByte(f *streamFrame, b byte, off int) {
	if f.keyBuf == nil {
		return
	}
	if len(f.keyBuf) >= q.cfg.maxKeyBytes {
		q.fail(StreamErrKeyLimit, off, "object key exceeds %d bytes", q.cfg.maxKeyBytes)
		return
	}
	f.keyBuf = append(f.keyBuf, b)
}

func (q *StreamQuery) onByte(b byte, off int) {
	switch q.state {
	case stRootWS:
		q.onRootWS(b, off)
	case stEnd:
		if isStreamWS(b) {
			return
		}
		q.fail(StreamErrExtraData, off, "unexpected byte %q after the root JSON value", b)
	case stObjKey:
		q.onObjKey(b, off)
	case stKeyStr:
		q.onKeyStr(b, off)
	case stColon:
		if isStreamWS(b) {
			return
		}
		if b != ':' {
			q.fail(StreamErrSyntax, off, "expected ':' after object key, got %q", b)
			return
		}
		q.state = stValue
	case stValue:
		q.onValueStart(b, off)
	case stStr:
		q.onStrValue(b, off)
	case stNum:
		q.onNumValue(b, off)
	case stLit:
		q.onLitValue(b, off)
	case stAfter:
		q.onAfterValue(b, off)
	case stCapture:
		q.onCapture(b, off)
	}
}

func (q *StreamQuery) onRootWS(b byte, off int) {
	if isStreamWS(b) {
		return
	}
	switch b {
	case '{':
		if !q.pushFrame('{', 0, off) {
			return
		}
		q.state = stObjKey
	case '[':
		if !q.pushFrame('[', 0, off) {
			return
		}
		q.state = stValue
	case '"':
		q.rootScalar = true
		q.scan = stringScan{}
		q.state = stStr
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		q.rootScalar = true
		q.num = numScan{}
		q.num.start(b)
		q.state = stNum
	case 't', 'f', 'n':
		q.rootScalar = true
		q.litStart(b)
		q.state = stLit
	default:
		q.fail(StreamErrSyntax, off, "expected a JSON value at the start of the document, got %q", b)
	}
}

func (q *StreamQuery) onObjKey(b byte, off int) {
	f := q.top()
	if isStreamWS(b) {
		return
	}
	if b == '}' {
		if !f.canClose {
			q.fail(StreamErrSyntax, off, "trailing comma before '}' in object")
			return
		}
		q.popFrame()
		return
	}
	if b != '"' {
		q.fail(StreamErrSyntax, off, "expected an object key string or '}', got %q", b)
		return
	}
	// Opening quote consumed; key content starts with the next byte.
	f.keyMatch = false
	f.keyEsc = false
	if f.route >= 0 && !q.committed {
		if f.keyBuf == nil {
			f.keyBuf = make([]byte, 0, 32)
		}
	} else {
		f.keyBuf = nil
	}
	q.scan = stringScan{}
	q.state = stKeyStr
}

func (q *StreamQuery) onKeyStr(b byte, off int) {
	f := q.top()
	closed, ok := q.scan.feed(b)
	if !ok {
		q.fail(StreamErrSyntax, off, "invalid escape or control character in object key")
		return
	}
	if closed {
		q.finishKey(off)
		return
	}
	if q.scan.hasEsc {
		f.keyEsc = true
	}
	q.appendKeyByte(f, b, off)
}

func (q *StreamQuery) finishKey(off int) {
	f := q.top()
	if q.err != nil {
		return
	}
	var key string
	if f.keyBuf != nil {
		if f.keyEsc {
			key = unescape(string(f.keyBuf))
		} else {
			key = string(f.keyBuf)
		}
	}
	f.keyMatch = false
	if f.route >= 0 && !q.committed && f.route < len(q.comps) {
		if key == q.comps[f.route].text {
			f.keyMatch = true
		}
	}
	f.keyBuf = nil
	q.state = stColon
}

// routeMatched reports whether the value about to be read in the top frame is
// the component targeted by the current route level.
func (q *StreamQuery) routeMatched(f *streamFrame) bool {
	if q.committed || f.route < 0 || f.route >= len(q.comps) {
		return false
	}
	if f.kind == '{' {
		return f.keyMatch
	}
	comp := q.comps[f.route]
	if idx, ok := parseUint(comp.text); ok && idx == uint64(f.elem) {
		return true
	}
	return false
}

func (q *StreamQuery) routeTerminal(f *streamFrame) bool {
	return f.route == len(q.comps)-1
}

func (q *StreamQuery) onValueStart(b byte, off int) {
	f := q.top()
	if isStreamWS(b) {
		return
	}
	if f.kind == '[' && b == ']' {
		if !f.canClose {
			q.fail(StreamErrSyntax, off, "trailing comma before ']' in array")
			return
		}
		q.popFrame()
		return
	}
	matched := q.routeMatched(f)
	terminal := matched && q.routeTerminal(f)
	switch b {
	case '"':
		if terminal {
			q.startCapture(b, off, String)
			return
		}
		q.scan = stringScan{}
		q.state = stStr
	case '{':
		if terminal {
			q.startCapture(b, off, JSON)
			return
		}
		route := -1
		if matched {
			route = f.route + 1
		}
		if !q.pushFrame('{', route, off) {
			return
		}
		q.state = stObjKey
	case '[':
		if terminal {
			q.startCapture(b, off, JSON)
			return
		}
		route := -1
		if matched {
			route = f.route + 1
		}
		if !q.pushFrame('[', route, off) {
			return
		}
		q.state = stValue
	case 't':
		if terminal {
			q.startCapture(b, off, True)
			return
		}
		q.litStart(b)
		q.state = stLit
	case 'f':
		if terminal {
			q.startCapture(b, off, False)
			return
		}
		q.litStart(b)
		q.state = stLit
	case 'n':
		if terminal {
			q.startCapture(b, off, Null)
			return
		}
		q.litStart(b)
		q.state = stLit
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if terminal {
			q.startCapture(b, off, Number)
			return
		}
		q.num = numScan{}
		q.num.start(b)
		q.state = stNum
	default:
		q.fail(StreamErrSyntax, off, "expected a JSON value, got %q", b)
	}
}

func (q *StreamQuery) onStrValue(b byte, off int) {
	closed, ok := q.scan.feed(b)
	if !ok {
		q.fail(StreamErrSyntax, off, "invalid escape or control character in string")
		return
	}
	if !closed {
		return
	}
	q.scan = stringScan{}
	if q.rootScalar {
		q.rootScalar = false
		q.state = stEnd
	} else {
		q.state = stAfter
	}
}

func (q *StreamQuery) onNumValue(b byte, off int) {
	term, ok := q.num.feed(b)
	if !ok {
		q.fail(StreamErrSyntax, off, "invalid JSON number")
		return
	}
	if !term {
		return
	}
	q.finishTokenOnDelimiter(b, off)
}

func (q *StreamQuery) litStart(b byte) {
	switch b {
	case 't':
		q.litWord = "true"
	case 'f':
		q.litWord = "false"
	case 'n':
		q.litWord = "null"
	default:
		q.litWord = ""
	}
	q.litPos = 1
}

func (q *StreamQuery) onLitValue(b byte, off int) {
	if q.litPos < len(q.litWord) {
		if b == q.litWord[q.litPos] {
			q.litPos++
			return
		}
		q.fail(StreamErrSyntax, off, "invalid JSON literal")
		return
	}
	if isStreamDelim(b) {
		q.finishTokenOnDelimiter(b, off)
		return
	}
	q.fail(StreamErrSyntax, off, "invalid JSON literal")
}

// finishTokenOnDelimiter is called when a scalar token ends because the
// current byte is the first delimiter. The delimiter is re-dispatched in the
// parent (or root-end) state so it is consumed exactly once.
func (q *StreamQuery) finishTokenOnDelimiter(b byte, off int) {
	if q.rootScalar && len(q.frames) == 0 {
		q.rootScalar = false
		q.state = stEnd
	} else {
		q.state = stAfter
	}
	q.onByte(b, off)
}

func (q *StreamQuery) onAfterValue(b byte, off int) {
	f := q.top()
	if isStreamWS(b) {
		return
	}
	if f == nil {
		// Should not happen: after a root scalar the state is stEnd.
		q.state = stEnd
		q.onByte(b, off)
		return
	}
	switch f.kind {
	case '{':
		switch b {
		case ',':
			f.canClose = false
			q.state = stObjKey
		case '}':
			q.popFrame()
		default:
			q.fail(StreamErrSyntax, off, "expected ',' or '}' after object value, got %q", b)
		}
	case '[':
		switch b {
		case ',':
			f.elem++
			f.canClose = false
			q.state = stValue
		case ']':
			q.popFrame()
		default:
			q.fail(StreamErrSyntax, off, "expected ',' or ']' after array element, got %q", b)
		}
	default:
		q.fail(StreamErrSyntax, off, "internal parser error: unknown frame kind %q", f.kind)
	}
}

// ---- target capture ----

func (q *StreamQuery) startCapture(first byte, off int, typ Type) {
	q.state = stCapture
	q.capFirst = true
	q.capType = typ
	q.capStart = off
	q.capBuf = q.capBuf[:0]
	q.capClose = q.capClose[:0]
	q.capInStr = false
	q.scan = stringScan{}
	q.num = numScan{}
	q.litWord = ""
	q.litPos = 0
	// Feed the value's first token byte through the capture scanner so that
	// opening quotes/brackets and number/literal starts are handled uniformly.
	q.onCapture(first, off)
}

func (q *StreamQuery) capAppend(b byte, off int) bool {
	if len(q.capBuf) >= q.cfg.maxValueBytes {
		q.fail(StreamErrValueLimit, off, "matched value exceeds %d bytes", q.cfg.maxValueBytes)
		return false
	}
	q.capBuf = append(q.capBuf, b)
	return true
}

func (q *StreamQuery) onCapture(b byte, off int) {
	first := q.capFirst
	q.capFirst = false
	switch q.capType {
	case String:
		// Every byte of the string token, including both quotes, is raw.
		if !q.capAppend(b, off) {
			return
		}
		if first {
			// The opening quote enters the string; it is not fed to the
			// closing-quote scanner.
			q.scan = stringScan{}
			return
		}
		closed, ok := q.scan.feed(b)
		if !ok {
			q.fail(StreamErrSyntax, off, "invalid escape or control character in matched string")
			return
		}
		if closed {
			q.commitCapture()
		}
	case JSON:
		q.captureContainerByte(b, off)
	case Number:
		if first {
			q.num.start(b)
			q.capAppend(b, off)
			return
		}
		term, ok := q.num.feed(b)
		if !ok {
			q.fail(StreamErrSyntax, off, "invalid matched number")
			return
		}
		if term {
			q.commitCapture()
			q.state = stAfter
			q.onByte(b, off)
			return
		}
		q.capAppend(b, off)
	case True, False, Null:
		if first {
			q.litStart(b)
			q.capAppend(b, off)
			return
		}
		word := q.litWord
		if q.litPos < len(word) {
			if b == word[q.litPos] {
				q.litPos++
				q.capAppend(b, off)
				return
			}
			q.fail(StreamErrSyntax, off, "invalid matched literal")
			return
		}
		if isStreamDelim(b) {
			q.commitCapture()
			q.state = stAfter
			q.onByte(b, off)
			return
		}
		q.fail(StreamErrSyntax, off, "invalid matched literal")
	default:
		q.fail(StreamErrSyntax, off, "internal parser error: unknown capture type")
	}
}

// captureContainerByte scans a captured object/array value. Every byte is
// buffered as raw; strings and bracket nesting are tracked so the exact end
// of the value is found without relying on the parent frame stack.
func (q *StreamQuery) captureContainerByte(b byte, off int) {
	if !q.capAppend(b, off) {
		return
	}
	if q.capInStr {
		closed, ok := q.scan.feed(b)
		if !ok {
			q.fail(StreamErrSyntax, off, "invalid escape or control character in matched JSON")
			return
		}
		if closed {
			q.capInStr = false
		}
		return
	}
	switch b {
	case '"':
		// Opening quote of an internal string. The first byte of the whole
		// captured value is itself an opening bracket, never a quote here.
		q.capInStr = true
		q.scan = stringScan{}
	case '{':
		q.capClose = append(q.capClose, '}')
	case '[':
		q.capClose = append(q.capClose, ']')
	case '}', ']':
		if len(q.capClose) == 0 || q.capClose[len(q.capClose)-1] != b {
			q.fail(StreamErrSyntax, off, "mismatched bracket in matched JSON value")
			return
		}
		q.capClose = q.capClose[:len(q.capClose)-1]
		if len(q.capClose) == 0 {
			q.commitCapture()
		}
	}
}

func (q *StreamQuery) commitCapture() {
	if q.err != nil {
		return
	}
	raw := string(q.capBuf)
	r := Result{
		Type:  q.capType,
		Raw:   raw,
		Index: q.capStart,
	}
	switch q.capType {
	case String:
		if len(raw) >= 2 {
			r.Str = unescape(raw[1 : len(raw)-1])
		}
	case Number:
		r.Num, _ = strconv.ParseFloat(raw, 64)
	case True:
		r.Type = True
	case False:
		r.Type = False
	case Null:
		r.Type = Null
	case JSON:
		r.Type = JSON
	}
	q.result = r
	q.committed = true
	q.state = stAfter
}

// ---- path compilation ----

// compileStreamPath splits a gjson dot path into components using the same
// backslash escaping rules as parseObjectPath, rejecting path features that
// the incremental queryer does not implement.
func compileStreamPath(path string) ([]streamComp, *StreamError) {
	if path == "" {
		return []streamComp{{text: ""}}, nil
	}
	if path[0] == '@' || path[0] == '!' || path[0] == '[' || path[0] == '{' {
		return nil, &StreamError{Kind: StreamErrPath, Offset: -1,
			Detail: "modifier, static and subselector paths are not supported by StreamQuery"}
	}
	if len(path) >= 2 && path[0] == '.' && path[1] == '.' {
		return nil, &StreamError{Kind: StreamErrPath, Offset: -1,
			Detail: "JSON Lines ('..') paths are not supported by StreamQuery"}
	}
	var comps []streamComp
	rest := path
	for {
		comp, next, more, wild, pipe, perr := parseStreamComponent(rest)
		if perr != nil {
			return nil, perr
		}
		if pipe {
			return nil, &StreamError{Kind: StreamErrPath, Offset: -1,
				Detail: "pipe chaining ('|') is not supported by StreamQuery"}
		}
		if wild {
			return nil, &StreamError{Kind: StreamErrPath, Offset: -1,
				Detail: "wildcards ('*' and '?') are not supported by StreamQuery; escape them with a backslash for literal keys"}
		}
		if more && len(next) > 0 && isDotPiperChar(next) {
			return nil, &StreamError{Kind: StreamErrPath, Offset: -1,
				Detail: "dot-pipe chaining with a subselector or modifier ('.[' , '.{' or '.@name') is not supported by StreamQuery"}
		}
		comps = append(comps, comp)
		if !more {
			break
		}
		rest = next
	}
	return comps, nil
}

// parseStreamComponent extracts the first dot-separated component from path.
// The returned text matches objectPathResult.part for the same prefix.
func parseStreamComponent(path string) (comp streamComp, next string, more bool, wild bool, pipe bool, perr *StreamError) {
	for i := 0; i < len(path); i++ {
		switch path[i] {
		case '|':
			comp.text = path[:i]
			pipe = true
			return
		case '.':
			comp.text = path[:i]
			next = path[i+1:]
			more = true
			return
		case '*', '?':
			wild = true
		case '\\':
			// Port of the escape-mode branch of parseObjectPath.
			epart := make([]byte, 0, len(path))
			epart = append(epart, path[:i]...)
			i++
			if i < len(path) {
				epart = append(epart, path[i])
				i++
				for ; i < len(path); i++ {
					switch path[i] {
					case '\\':
						i++
						if i < len(path) {
							epart = append(epart, path[i])
						}
					case '.':
						comp.text = string(epart)
						next = path[i+1:]
						more = true
						return
					case '|':
						comp.text = string(epart)
						pipe = true
						return
					case '*', '?':
						wild = true
						epart = append(epart, path[i])
					default:
						epart = append(epart, path[i])
					}
				}
			}
			comp.text = string(epart)
			return
		}
	}
	comp.text = path
	return
}

// stringScan is the incremental counterpart of the string-escape scanning in
// parseString/unescape: it tracks backslash and \u state across chunks and
// validates escape sequences.
type stringScan struct {
	esc     bool
	uniLeft int
	hasEsc  bool
}

// feed processes one content byte of a JSON string (the opening quote is not
// fed; the closing quote is). It returns closed=true when the fed byte is the
// unescaped closing quote.
func (s *stringScan) feed(b byte) (closed bool, ok bool) {
	if s.uniLeft > 0 {
		if !isHexByte(b) {
			return false, false
		}
		s.uniLeft--
		return false, true
	}
	if s.esc {
		s.esc = false
		switch b {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			return false, true
		case 'u':
			s.uniLeft = 4
			s.hasEsc = true
			return false, true
		default:
			return false, false
		}
	}
	switch b {
	case '"':
		return true, true
	case '\\':
		s.esc = true
		s.hasEsc = true
		return false, true
	default:
		if b < 0x20 {
			return false, false
		}
		return false, true
	}
}

// numScan is an incremental JSON number grammar checker. The first byte is
// fed to start; subsequent bytes to feed. A terminate result means the byte
// is a delimiter that ends the number and is not part of the raw token.
type numScan struct {
	state uint8
}

const (
	numStartState uint8 = iota
	numMinus
	numZero
	numInt
	numDot
	numFrac
	numExp
	numExpSign
	numExpDig
)

func (n *numScan) start(b byte) {
	switch {
	case b == '-':
		n.state = numMinus
	case b == '0':
		n.state = numZero
	case b >= '1' && b <= '9':
		n.state = numInt
	}
}

func (n *numScan) feed(b byte) (terminate bool, valid bool) {
	digit := b >= '0' && b <= '9'
	switch n.state {
	case numMinus:
		switch {
		case b == '0':
			n.state = numZero
		case b >= '1' && b <= '9':
			n.state = numInt
		default:
			return false, false
		}
		return false, true
	case numZero:
		switch {
		case b == '.':
			n.state = numDot
			return false, true
		case b == 'e' || b == 'E':
			n.state = numExp
			return false, true
		case isStreamDelim(b):
			return true, true
		default:
			return false, false
		}
	case numInt:
		switch {
		case digit:
			return false, true
		case b == '.':
			n.state = numDot
			return false, true
		case b == 'e' || b == 'E':
			n.state = numExp
			return false, true
		case isStreamDelim(b):
			return true, true
		default:
			return false, false
		}
	case numDot:
		if digit {
			n.state = numFrac
			return false, true
		}
		return false, false
	case numFrac:
		switch {
		case digit:
			return false, true
		case b == 'e' || b == 'E':
			n.state = numExp
			return false, true
		case isStreamDelim(b):
			return true, true
		default:
			return false, false
		}
	case numExp:
		switch {
		case b == '+' || b == '-':
			n.state = numExpSign
			return false, true
		case digit:
			n.state = numExpDig
			return false, true
		default:
			return false, false
		}
	case numExpSign:
		if digit {
			n.state = numExpDig
			return false, true
		}
		return false, false
	case numExpDig:
		switch {
		case digit:
			return false, true
		case isStreamDelim(b):
			return true, true
		default:
			return false, false
		}
	}
	return false, false
}

// complete reports whether the number is in a valid final state at EOF.
func (n *numScan) complete() bool {
	switch n.state {
	case numZero, numInt, numFrac, numExpDig:
		return true
	}
	return false
}
