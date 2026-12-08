package gjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

// streamFeedChunks feeds data to a fresh StreamQuery in fixed-size chunks and
// returns the Finish result. A chunk size <= 0 means a single Write.
func streamFeedChunks(t *testing.T, data []byte, path string, size int, opts ...StreamOption) (Result, error) {
	t.Helper()
	q := NewStreamQuery(path, opts...)
	if size <= 0 || size >= len(data) {
		if _, err := q.Write(data); err != nil {
			return Result{}, err
		}
	} else {
		for i := 0; i < len(data); i += size {
			end := i + size
			if end > len(data) {
				end = len(data)
			}
			if _, err := q.Write(data[i:end]); err != nil {
				return Result{}, err
			}
		}
	}
	return q.Finish()
}

// streamFeedRandomChunks feeds data using seeded random chunk sizes.
func streamFeedRandomChunks(t *testing.T, data []byte, path string, seed uint64, opts ...StreamOption) (Result, error) {
	t.Helper()
	rnd := rand.New(rand.NewPCG(seed, 0x139))
	q := NewStreamQuery(path, opts...)
	for i := 0; i < len(data); {
		n := 1 + rnd.IntN(64)
		end := i + n
		if end > len(data) {
			end = len(data)
		}
		if _, err := q.Write(data[i:end]); err != nil {
			return Result{}, err
		}
		i = end
	}
	return q.Finish()
}

// assertStreamResult compares every observable Result field with the
// one-shot Get result for the same bytes and path.
func assertStreamResult(t *testing.T, got Result, want Result, label string) {
	t.Helper()
	if got.Type != want.Type {
		t.Errorf("%s: Type mismatch: stream=%v get=%v", label, got.Type, want.Type)
	}
	if got.Raw != want.Raw {
		t.Errorf("%s: Raw mismatch:\n stream=%q\n get   =%q", label, got.Raw, want.Raw)
	}
	if got.Str != want.Str {
		t.Errorf("%s: Str mismatch:\n stream=%q\n get   =%q", label, got.Str, want.Str)
	}
	if got.Num != want.Num {
		t.Errorf("%s: Num mismatch: stream=%v get=%v", label, got.Num, want.Num)
	}
	if got.Index != want.Index {
		t.Errorf("%s: Index mismatch: stream=%d get=%d", label, got.Index, want.Index)
	}
	if len(got.Indexes) != len(want.Indexes) {
		t.Errorf("%s: Indexes mismatch: stream=%v get=%v", label, got.Indexes, want.Indexes)
	}
	if got.String() != want.String() {
		t.Errorf("%s: String mismatch: stream=%q get=%q", label, got.String(), want.String())
	}
}

// streamFixedCases are the fixed samples mandated by the task: nested arrays,
// escaped keys, cross-chunk emoji and numbers, all compared against Get.
var streamFixedCases = []struct {
	name string
	json string
	path string
}{
	{
		name: "nested-arrays",
		json: `{"items":[["a","b"],["c",["d","e"]],[{"k":1},[2,3]]]}`,
		path: `items.1.1.0`,
	},
	{
		name: "nested-arrays-deep",
		json: `{"m":{"list":[[["x"]]],"n":0}}`,
		path: `m.list.0.0.0`,
	},
	{
		name: "array-index-root",
		json: `[10,20,[30,40],{"z":5}]`,
		path: `2.1`,
	},
	{
		name: "escaped-dot-key",
		json: `{"a.b":{"c.d":7},"plain":1}`,
		path: `a\.b.c\.d`,
	},
	{
		name: "unicode-escaped-key",
		json: "{\"a\\u002eb\": 9, \"ok\": true}",
		path: `a\.b`,
	},
	{
		name: "escaped-backslash-key",
		json: `{"a\\b": 5}`,
		path: `a\\b`,
	},
	{
		name: "escaped-star-key",
		json: `{"*":"star","key*v":"kv","key?v":"kq"}`,
		path: `key\*v`,
	},
	{
		name: "escaped-question-key",
		json: `{"key?v":"kq"}`,
		path: `key\?v`,
	},
	{
		name: "emoji-raw-value",
		json: `{"e":"😀"}`,
		path: `e`,
	},
	{
		name: "emoji-zwj-sequence",
		json: `{"e":"go 🏃‍♂️ now"}`,
		path: `e`,
	},
	{
		name: "emoji-raw-key",
		json: `{"😀":1,"a":2}`,
		path: `😀`,
	},
	{
		name: "emoji-unicode-escape-split",
		json: `{"e":"lock 🔓 run 🏃 OK: ❤️"}`,
		path: `e`,
	},
	{
		name: "emoji-u-surrogate-escapes",
		json: `{"e":"KO: \ud83d\udd13, \ud83c\udfc3 OK: \u2764\ufe0f"}`,
		path: `e`,
	},
	{
		name: "unicode-key-u-escape",
		json: "{\"\\u00e9\":1,\"\\uD83D\\uDE00\":2}",
		path: `é`,
	},
	{
		name: "number-float-exponent",
		json: `{"n":-0.000123E+4,"i":42,"z":-0}`,
		path: `n`,
	},
	{
		name: "number-big-int",
		json: `{"big":9007199254740993}`,
		path: `big`,
	},
	{
		name: "all-literal-types",
		json: `{"nul":null,"t":true,"f":false,"s":"str","o":{"x":1},"a":[1]}`,
		path: `nul`,
	},
	{
		name: "target-container-object",
		json: `{"meta":{"id":7,"tags":["a","b"]},"v":1}`,
		path: `meta`,
	},
	{
		name: "target-container-array",
		json: `{"list":[{"a":1},{"b":2}],"v":1}`,
		path: `list`,
	},
	{
		name: "empty-containers",
		json: `{"eo":{},"ea":[]}`,
		path: `eo`,
	},
	{
		name: "whitespace-padded",
		json: "  \n\t{ \"a\" : [ 1 , { \"b\" : 2 } ] } \r\n",
		path: `a.1.b`,
	},
	{
		name: "string-with-quotes-and-escapes",
		json: `{"s":"he said \"hi\" \\ path \n newline \t tab"}`,
		path: `s`,
	},
}

func TestStreamQueryFixedSamples(t *testing.T) {
	for _, tc := range streamFixedCases {
		t.Run(tc.name, func(t *testing.T) {
			want := Get(tc.json, tc.path)
			if !want.Exists() {
				t.Fatalf("reference Get returned no result for %q / %q", tc.json, tc.path)
			}
			// Whole-document one-shot through the queryer.
			got, err := StreamGet([]byte(tc.json), tc.path)
			if err != nil {
				t.Fatalf("StreamGet: %v", err)
			}
			assertStreamResult(t, got, want, tc.name+"/whole")
			// Every fixed chunk size, including one byte.
			for _, size := range []int{1, 2, 3, 4, 5, 7, 8, 13, 32, 64, 128} {
				got, err := streamFeedChunks(t, []byte(tc.json), tc.path, size)
				if err != nil {
					t.Fatalf("chunk size %d: %v", size, err)
				}
				assertStreamResult(t, got, want, fmt.Sprintf("%s/size=%d", tc.name, size))
			}
			// Deterministic random chunkings.
			for seed := uint64(1); seed <= 20; seed++ {
				got, err := streamFeedRandomChunks(t, []byte(tc.json), tc.path, seed)
				if err != nil {
					t.Fatalf("random seed %d: %v", seed, err)
				}
				assertStreamResult(t, got, want, fmt.Sprintf("%s/seed=%d", tc.name, seed))
			}
		})
	}
}

// TestStreamQueryEverySplitPoint splits each small fixed sample at every
// possible byte boundary into exactly two chunks (and also exercises an empty
// leading chunk), proving byte-level and cross-token equivalence.
func TestStreamQueryEverySplitPoint(t *testing.T) {
	for _, tc := range streamFixedCases {
		data := []byte(tc.json)
		if len(data) > 400 {
			continue // large samples are covered by chunk-size/random runs
		}
		want := Get(tc.json, tc.path)
		for k := 0; k <= len(data); k++ {
			q := NewStreamQuery(tc.path)
			if _, err := q.Write(data[:k]); err != nil {
				t.Fatalf("%s split %d: first Write: %v", tc.name, k, err)
			}
			if _, err := q.Write(data[k:]); err != nil {
				t.Fatalf("%s split %d: second Write: %v", tc.name, k, err)
			}
			got, err := q.Finish()
			if err != nil {
				t.Fatalf("%s split %d: Finish: %v", tc.name, k, err)
			}
			assertStreamResult(t, got, want, fmt.Sprintf("%s/split=%d", tc.name, k))
		}
	}
}

// TestStreamQueryEscapePathCorpus replays every path from TestEscapePath with
// one-byte chunks and compares against Get.
func TestStreamQueryEscapePathCorpus(t *testing.T) {
	doc := `{
		"test":{
			"*":"valZ",
			"*v":"val0",
			"keyv*":"val1",
			"key*v":"val2",
			"keyv?":"val3",
			"key?v":"val4",
			"keyv.":"val5",
			"key.v":"val6",
			"keyk*":{"key?":"val7"}
		}
	}`
	paths := []struct{ path, expect string }{
		{`test.\*`, "valZ"},
		{`test.\*v`, "val0"},
		{`test.keyv\*`, "val1"},
		{`test.key\*v`, "val2"},
		{`test.keyv\?`, "val3"},
		{`test.key\?v`, "val4"},
		{`test.keyv\.`, "val5"},
		{`test.key\.v`, "val6"},
		{`test.keyk\*.key\?`, "val7"},
	}
	for _, tc := range paths {
		want := Get(doc, tc.path)
		if want.String() != tc.expect {
			t.Fatalf("reference Get(%q) = %q, want %q", tc.path, want.String(), tc.expect)
		}
		got, err := streamFeedChunks(t, []byte(doc), tc.path, 1)
		if err != nil {
			t.Fatalf("path %q: %v", tc.path, err)
		}
		assertStreamResult(t, got, want, tc.path)
		if got.String() != tc.expect {
			t.Fatalf("stream path %q = %q, want %q", tc.path, got.String(), tc.expect)
		}
	}
}

func TestStreamQueryNoMatch(t *testing.T) {
	doc := `{"name":"Tom","children":["Sara","Alex"],"meta":{"age":37}}`
	missing := []string{
		`nope`,
		`name.first`, // name is a string, no child path
		`children.3`, // index out of range
		`children.x`, // non-numeric index in array
		`meta.age.extra`,
		``, // empty path matches an empty-named key, which does not exist here
	}
	for _, path := range missing {
		q := NewStreamQuery(path)
		if _, err := q.Write([]byte(doc)); err != nil {
			t.Fatalf("path %q Write: %v", path, err)
		}
		got, err := q.Finish()
		if err != nil {
			t.Fatalf("path %q: expected no-match Result, got error %v", path, err)
		}
		if got.Exists() {
			t.Fatalf("path %q: expected zero Result, got %+v", path, got)
		}
		want := Get(doc, path)
		if want.Exists() {
			t.Fatalf("reference Get(%q) unexpectedly exists: %+v", path, want)
		}
	}
	// A complete valid root scalar behaves like Get: empty Result, no error.
	for _, scalar := range []string{`123`, `"hello"`, `true`, `null`, `-0.5`} {
		got, err := StreamGet([]byte(scalar), "anything")
		if err != nil {
			t.Fatalf("root scalar %q: %v", scalar, err)
		}
		if got.Exists() {
			t.Fatalf("root scalar %q: expected empty result, got %+v", scalar, got)
		}
	}
}

func TestStreamQueryErrors(t *testing.T) {
	cases := []struct {
		name   string
		doc    string
		path   string
		kind   StreamErrorKind
		offset int // -1 to skip exact offset assertion
	}{
		{"empty", "", "a", StreamErrTruncated, 0},
		{"whitespace-only", "   \n", "a", StreamErrTruncated, 4},
		{"truncated-object", `{"a":1`, "a", StreamErrTruncated, 6},
		{"truncated-array-match-closed", `[1,2`, "1", StreamErrTruncated, 4},
		{"truncated-string", `{"a":"abc`, "a", StreamErrTruncated, 9},
		{"truncated-deep", `{"a":{"b":[1,2`, "a.b.1", StreamErrTruncated, 14},
		{"bad-value", `{"a":}`, "a", StreamErrSyntax, 5},
		{"missing-comma-object", `{"a":1 "b":2}`, "a", StreamErrSyntax, 7},
		{"missing-colon", `{"a" 1}`, "a", StreamErrSyntax, 5},
		{"trailing-comma-object", `{"a":1,}`, "a", StreamErrSyntax, 7},
		{"trailing-comma-array", `[1,2,]`, "0", StreamErrSyntax, 5},
		{"leading-zero-number", `{"a":01}`, "a", StreamErrSyntax, 6},
		{"bad-escape", `{"a":"\x"}`, "a", StreamErrSyntax, 7},
		{"bad-unicode-escape", `{"a":"\u12"}`, "a", StreamErrSyntax, 10},
		{"control-char-in-string", "{\"a\":\"x\x01y\"}", "a", StreamErrSyntax, 7},
		{"bad-literal", `{"a":truex}`, "a", StreamErrSyntax, 9},
		{"mismatched-bracket-capture", `{"a":{"x":1]}}`, "a", StreamErrSyntax, 11},
		{"extra-object", `{"a":1}{"b":2}`, "a", StreamErrExtraData, 7},
		{"extra-scalar", `{"a":1} 42`, "a", StreamErrExtraData, 8},
		{"extra-junk", `{"a":1} garbage`, "a", StreamErrExtraData, 8},
		{"extra-array", `[1,2] [3]`, "0", StreamErrExtraData, 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Feed one byte at a time so any boundary-specific issue surfaces.
			q := NewStreamQuery(tc.path)
			for i := 0; i < len(tc.doc); i++ {
				_, _ = q.Write([]byte{tc.doc[i]})
			}
			got, err := q.Finish()
			if err == nil {
				t.Fatalf("expected error %v, got result %+v", tc.kind, got)
			}
			var se *StreamError
			if !errors.As(err, &se) {
				t.Fatalf("expected *StreamError, got %T: %v", err, err)
			}
			if se.Kind != tc.kind {
				t.Fatalf("kind = %v, want %v (err=%v)", se.Kind, tc.kind, err)
			}
			if !errors.Is(err, sentinelForKind(tc.kind)) {
				t.Fatalf("errors.Is(%v, %v) = false", err, sentinelForKind(tc.kind))
			}
			if tc.offset >= 0 && se.Offset != tc.offset {
				t.Fatalf("offset = %d, want %d (err=%v)", se.Offset, tc.offset, err)
			}
			if !reflect.DeepEqual(got, Result{}) {
				t.Fatalf("error path must return zero Result, got %+v", got)
			}
		})
	}
}

func sentinelForKind(k StreamErrorKind) error {
	switch k {
	case StreamErrTruncated:
		return ErrStreamTruncated
	case StreamErrSyntax:
		return ErrStreamSyntax
	case StreamErrExtraData:
		return ErrStreamExtraData
	case StreamErrDepthLimit:
		return ErrStreamDepthLimit
	case StreamErrValueLimit:
		return ErrStreamValueLimit
	case StreamErrKeyLimit:
		return ErrStreamKeyLimit
	case StreamErrPath:
		return ErrStreamPath
	default:
		return nil
	}
}

// TestStreamQueryMalformedEndsAgainstGet records the deliberate contract
// difference: one-shot Get returns a match from a prefix of a malformed
// document, while the incremental queryer reports the malformed end.
func TestStreamQueryMalformedEndsAgainstGet(t *testing.T) {
	cases := []struct {
		doc, path, getRaw string
	}{
		{`{"a":1`, "a", "1"},
		{`[1,2`, "1", "2"},
		{`{"a":1,}`, "a", "1"},
		{`{"a":1 "b":2}`, "a", "1"},
	}
	for _, tc := range cases {
		if r := Get(tc.doc, tc.path); r.Raw != tc.getRaw {
			t.Fatalf("Get(%q,%q) Raw=%q want %q", tc.doc, tc.path, r.Raw, tc.getRaw)
		}
		_, err := StreamGet([]byte(tc.doc), tc.path)
		if err == nil {
			t.Fatalf("streamer accepted malformed document %q", tc.doc)
		}
		var se *StreamError
		if !errors.As(err, &se) || (se.Kind != StreamErrTruncated && se.Kind != StreamErrSyntax) {
			t.Fatalf("expected truncation/syntax StreamError, got %v", err)
		}
	}
}

func TestStreamQueryResetReuse(t *testing.T) {
	q := NewStreamQuery("a")
	// First document.
	if _, err := q.Write([]byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	r1, err := q.Finish()
	if err != nil || r1.Raw != "1" || r1.Index != 5 {
		t.Fatalf("first run: r=%+v err=%v", r1, err)
	}
	// Finish is idempotent.
	r1b, err := q.Finish()
	if err != nil || !reflect.DeepEqual(r1b, r1) {
		t.Fatalf("second Finish: r=%+v err=%v", r1b, err)
	}
	// Reset and reuse with a different document (same path).
	q.Reset()
	if _, err := q.Write([]byte(`{"a":"two"}`)); err != nil {
		t.Fatal(err)
	}
	r2, err := q.Finish()
	if err != nil || r2.Raw != `"two"` || r2.Str != "two" {
		t.Fatalf("second run: r=%+v err=%v", r2, err)
	}
	// Reset after an error clears it.
	q.Reset()
	if _, err := q.Write([]byte(`{"a":`)); err != nil {
		t.Fatalf("Write should not fail before Finish for truncation: %v", err)
	}
	if _, err := q.Finish(); !errors.Is(err, ErrStreamTruncated) {
		t.Fatalf("expected truncation, got %v", err)
	}
	q.Reset()
	if _, err := q.Write([]byte(`{"a":[10,20]}`)); err != nil {
		t.Fatal(err)
	}
	r3, err := q.Finish()
	if err != nil || r3.Raw != `[10,20]` || r3.Type != JSON {
		t.Fatalf("third run after error reset: r=%+v err=%v", r3, err)
	}
	// Reset mid-stream discards a partial document.
	q.Reset()
	q.Write([]byte(`{"a":"partial`))
	q.Reset()
	q.Write([]byte(`{"a":"complete"}`))
	r4, err := q.Finish()
	if err != nil || r4.Str != "complete" {
		t.Fatalf("reset mid-stream: r=%+v err=%v", r4, err)
	}
}

func TestStreamQueryLimits(t *testing.T) {
	t.Run("depth", func(t *testing.T) {
		// Five nested containers, path walks all five.
		doc := `{"a":{"b":{"c":{"d":{"e":1}}}}}`
		path := `a.b.c.d.e`
		got, err := StreamGet([]byte(doc), path, WithStreamMaxDepth(6))
		if err != nil {
			t.Fatalf("depth 6 should accept five frames: %v", err)
		}
		if got.Raw != "1" {
			t.Fatalf("got Raw=%q", got.Raw)
		}
		_, err = StreamGet([]byte(doc), path, WithStreamMaxDepth(4))
		if !errors.Is(err, ErrStreamDepthLimit) {
			t.Fatalf("expected depth limit, got %v", err)
		}
		var se *StreamError
		if errors.As(err, &se) && se.Offset < 0 {
			t.Fatalf("depth error should carry offset: %+v", se)
		}
	})
	t.Run("depth-ignored-subtree", func(t *testing.T) {
		// Deep nesting inside an ignored sibling must still be bounded.
		doc := `{"noise":[[[[[1]]]]],"target":42}`
		_, err := StreamGet([]byte(doc), "target", WithStreamMaxDepth(3))
		if !errors.Is(err, ErrStreamDepthLimit) {
			t.Fatalf("expected depth limit from ignored subtree, got %v", err)
		}
		got, err := StreamGet([]byte(doc), "target", WithStreamMaxDepth(10))
		if err != nil || got.Raw != "42" {
			t.Fatalf("within depth limit: r=%+v err=%v", got, err)
		}
	})
	t.Run("value-size", func(t *testing.T) {
		doc := `{"a":"` + strings.Repeat("y", 200) + `"}`
		_, err := StreamGet([]byte(doc), "a", WithStreamMaxValueBytes(32))
		if !errors.Is(err, ErrStreamValueLimit) {
			t.Fatalf("expected value limit, got %v", err)
		}
		got, err := StreamGet([]byte(doc), "a", WithStreamMaxValueBytes(1024))
		if err != nil || got.Str != strings.Repeat("y", 200) {
			t.Fatalf("large enough cap: r=%+v err=%v", got, err)
		}
	})
	t.Run("key-size", func(t *testing.T) {
		key := strings.Repeat("k", 200)
		doc := `{"` + key + `":1}`
		_, err := StreamGet([]byte(doc), key, WithStreamMaxKeyBytes(32))
		if !errors.Is(err, ErrStreamKeyLimit) {
			t.Fatalf("expected key limit, got %v", err)
		}
	})
	t.Run("zero-options-keep-defaults", func(t *testing.T) {
		doc := `{"a":[` + strings.Repeat("1,", 500) + `1]}`
		got, err := StreamGet([]byte(doc), "a",
			WithStreamMaxDepth(0), WithStreamMaxValueBytes(0), WithStreamMaxKeyBytes(0))
		if err != nil {
			t.Fatalf("zero options should keep defaults: %v", err)
		}
		if got.Type != JSON || !strings.HasPrefix(got.Raw, "[") || !strings.HasSuffix(got.Raw, "]") {
			t.Fatalf("unexpected result %+v", got)
		}
		if len(strings.Split(got.Raw, ",")) != 501 {
			t.Fatalf("expected 501 array elements in raw, got %d commas-ish", strings.Count(got.Raw, ","))
		}
	})
}

// TestStreamQueryLargeIgnoredPrefix verifies that a large ignored subtree is
// scanned but never buffered as a whole, and that the answer and offset match
// Get.
func TestStreamQueryLargeIgnoredPrefix(t *testing.T) {
	var b strings.Builder
	b.WriteString(`{"pad":"`)
	b.WriteString(strings.Repeat("x", 200_000))
	b.WriteString(`","noise":[`)
	for i := 0; i < 20_000; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"id":`)
		fmt.Fprintf(&b, "%d", i)
		b.WriteString(`}`)
	}
	b.WriteString(`],"target":42,"tail":"`)
	b.WriteString(strings.Repeat("z", 50_000))
	b.WriteString(`"}`)
	doc := b.String()
	path := "target"
	want := Get(doc, path)
	if want.Raw != "42" {
		t.Fatalf("reference target Raw=%q", want.Raw)
	}

	q := NewStreamQuery(path)
	// Feed in small random-ish chunks (not one Write per byte).
	data := []byte(doc)
	chunk := 4096
	for i := 0; i < len(data); i += chunk {
		end := min(i+chunk, len(data))
		if _, err := q.Write(data[i:end]); err != nil {
			t.Fatalf("Write at %d: %v", i, err)
		}
	}
	got, err := q.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	assertStreamResult(t, got, want, "large-prefix")

	// Structural memory check: after Finish the frame stack is empty and the
	// only accumulated payload is the tiny target value. The 250KB+ of
	// ignored prefix/noise must not be held in any query buffer.
	if len(q.frames) != 0 {
		t.Fatalf("frames not drained: %d", len(q.frames))
	}
	if len(q.capBuf) > 16 {
		t.Fatalf("target capture buffer unexpectedly large: %d bytes", len(q.capBuf))
	}
	for _, f := range q.frames {
		if len(f.keyBuf) > 0 {
			t.Fatalf("key buffer retained: %d", len(f.keyBuf))
		}
	}
}

func TestStreamQueryIOAdapters(t *testing.T) {
	doc := `{"users":[{"name":"Ada"},{"name":"Grace"}],"count":2}`
	path := `users.1.name`
	want := Get(doc, path)

	// io.Writer via io.Copy.
	q := NewStreamQuery(path)
	if _, err := io.Copy(q, bytes.NewReader([]byte(doc))); err != nil {
		t.Fatalf("io.Copy: %v", err)
	}
	got, err := q.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	assertStreamResult(t, got, want, "io.Copy")

	// StreamGetReader with a small reader buffer path.
	got2, err := StreamGetReader(strings.NewReader(doc), path)
	if err != nil {
		t.Fatalf("StreamGetReader: %v", err)
	}
	assertStreamResult(t, got2, want, "StreamGetReader")

	// NewStream alias and StreamGet one-shot.
	got3, err := StreamGet([]byte(doc), path)
	if err != nil {
		t.Fatalf("StreamGet: %v", err)
	}
	assertStreamResult(t, got3, want, "StreamGet")
	var _ *Stream = NewStream(path)
}

func TestStreamQueryPathErrors(t *testing.T) {
	badPaths := []string{
		`name.*`,   // unescaped wildcard
		`name.?`,   // unescaped wildcard
		`a|b`,      // pipe
		`a.b|c`,    // pipe after component
		`@this`,    // modifier
		`!static`,  // static path
		`[name]`,   // subselector
		`{name}`,   // subselector
		`a.[name]`, // dot-pipe subselector
		`..name`,   // JSON lines
	}
	for _, p := range badPaths {
		_, err := StreamGet([]byte(`{"name":"x","a":1,"b":2}`), p)
		if !errors.Is(err, ErrStreamPath) {
			t.Fatalf("path %q: expected ErrStreamPath, got %v", p, err)
		}
		// The queryer itself must surface the same error from Finish.
		q := NewStreamQuery(p)
		_, ferr := q.Finish()
		if !errors.Is(ferr, ErrStreamPath) {
			t.Fatalf("path %q Finish: expected ErrStreamPath, got %v", p, ferr)
		}
	}
	// Escaped wildcards are valid literal keys and must NOT be path errors.
	if _, err := StreamGet([]byte(`{"a*b":1}`), `a\*b`); err != nil {
		t.Fatalf("escaped wildcard path: %v", err)
	}
}

// streamTree is a random JSON tree with a recorded reachable path.
type streamTree struct {
	doc  string
	path string
	want Result
}

func streamBuildRandomTree(rnd *rand.Rand) streamTree {
	keyPool := []string{
		"name", "age", "a.b", `a\b`, "k*v", "q?v", "emoji😀", "plain",
		"", "with space", "ünïcode",
	}
	var build func(depth int) any
	build = func(depth int) any {
		if depth > 3 || rnd.IntN(3) == 0 {
			switch rnd.IntN(6) {
			case 0:
				return rnd.IntN(1000)
			case 1:
				return float64(rnd.IntN(100000)) / 100.0
			case 2:
				return streamRandString(rnd, 8) + " 😀 \"q\" \\ n"
			case 3:
				return rnd.IntN(2) == 0
			case 4:
				return nil
			default:
				return strings.Repeat("z", rnd.IntN(50))
			}
		}
		switch rnd.IntN(2) {
		case 0:
			m := map[string]any{}
			n := 1 + rnd.IntN(4)
			for i := 0; i < n; i++ {
				k := keyPool[rnd.IntN(len(keyPool))]
				m[k+fmt.Sprintf("_%d", i)] = build(depth + 1)
			}
			return m
		default:
			a := make([]any, 0, 1+rnd.IntN(4))
			n := 1 + rnd.IntN(4)
			for i := 0; i < n; i++ {
				a = append(a, build(depth+1))
			}
			return a
		}
	}
	root := build(0)
	data, err := json.Marshal(root)
	if err != nil {
		panic(err)
	}
	// Walk the tree to pick a concrete reachable path.
	var comps []string
	cur := any(root)
	for depth := 0; depth < 5; depth++ {
		switch v := cur.(type) {
		case map[string]any:
			if len(v) == 0 {
				return streamTree{doc: string(data)}
			}
			keys := make([]string, 0, len(v))
			for k := range v {
				keys = append(keys, k)
			}
			k := keys[rnd.IntN(len(keys))]
			comps = append(comps, streamEscapePathKey(k))
			cur = v[k]
		case []any:
			if len(v) == 0 {
				return streamTree{doc: string(data)}
			}
			idx := rnd.IntN(len(v))
			comps = append(comps, fmt.Sprintf("%d", idx))
			cur = v[idx]
		default:
			return streamTree{doc: string(data)}
		}
	}
	if len(comps) == 0 {
		return streamTree{doc: string(data)}
	}
	path := strings.Join(comps, ".")
	return streamTree{doc: string(data), path: path, want: Get(string(data), path)}
}

// streamEscapePathKey escapes a literal object key for a gjson dot path.
func streamEscapePathKey(k string) string {
	var b strings.Builder
	for _, r := range k {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '.':
			b.WriteString(`\.`)
		case '*':
			b.WriteString(`\*`)
		case '?':
			b.WriteString(`\?`)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// streamRandString returns a short random ASCII string.
func streamRandString(rnd *rand.Rand, n int) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = charset[rnd.IntN(len(charset))]
	}
	return string(b)
}

func TestStreamQueryRandomDifferential(t *testing.T) {
	rnd := rand.New(rand.NewPCG(20261209, 139))
	for i := 0; i < 120; i++ {
		tree := streamBuildRandomTree(rnd)
		if tree.path == "" || !tree.want.Exists() {
			continue
		}
		label := fmt.Sprintf("rand-%d path=%s doc=%.120s", i, tree.path, tree.doc)
		// Whole.
		got, err := StreamGet([]byte(tree.doc), tree.path)
		if err != nil {
			t.Fatalf("%s: whole StreamGet: %v", label, err)
		}
		assertStreamResult(t, got, tree.want, label+"/whole")
		// One byte chunks.
		got, err = streamFeedChunks(t, []byte(tree.doc), tree.path, 1)
		if err != nil {
			t.Fatalf("%s: byte chunks: %v", label, err)
		}
		assertStreamResult(t, got, tree.want, label+"/bytes")
		// Random chunking.
		got, err = streamFeedRandomChunks(t, []byte(tree.doc), tree.path, uint64(i+1))
		if err != nil {
			t.Fatalf("%s: random chunks: %v", label, err)
		}
		assertStreamResult(t, got, tree.want, label+"/random")
	}
}

// TestStreamQueryRandomNoMatch ensures random complete documents never produce
// spurious errors through the whole-document validator.
func TestStreamQueryRandomValidDocuments(t *testing.T) {
	rnd := rand.New(rand.NewPCG(4242, 7))
	for i := 0; i < 60; i++ {
		tree := streamBuildRandomTree(rnd)
		q := NewStreamQuery("definitely.absent.key")
		if _, err := q.Write([]byte(tree.doc)); err != nil {
			t.Fatalf("doc %d Write: %v\n%s", i, err, tree.doc)
		}
		got, err := q.Finish()
		if err != nil {
			t.Fatalf("doc %d should validate: %v\n%s", i, err, tree.doc)
		}
		if got.Exists() {
			t.Fatalf("doc %d unexpected match: %+v", i, got)
		}
		if !Valid(tree.doc) {
			t.Fatalf("generated doc is not valid according to Valid:\n%s", tree.doc)
		}
	}
}
