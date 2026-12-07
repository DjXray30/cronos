package api

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"cronos/internal/workflow"
)

const validKey = "123e4567-e89b-42d3-a456-426614174000"

// --- US-1: well-formed requests ---

func TestParseIdempotencyKey_Accepted(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{name: "lowercase v4", in: validKey, want: validKey},
		{name: "uppercase", in: "123E4567-E89B-42D3-A456-426614174ABC", want: "123e4567-e89b-42d3-a456-426614174abc"},
		{name: "mixed case", in: "123e4567-E89b-42d3-A456-426614174aBc", want: "123e4567-e89b-42d3-a456-426614174abc"},
		{name: "non-v4 version", in: "123e4567-e89b-12d3-a456-426614174000", want: "123e4567-e89b-12d3-a456-426614174000"},
		{name: "nil UUID", in: "00000000-0000-0000-0000-000000000000", want: "00000000-0000-0000-0000-000000000000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseIdempotencyKey([]string{tt.in})
			if err != nil {
				t.Fatalf("parseIdempotencyKey(%q) = %v", tt.in, err)
			}
			if got != tt.want {
				t.Errorf("parseIdempotencyKey(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func mustDecode(t *testing.T, body string) workflow.NewWorkflow {
	t.Helper()
	in, err := decodeSubmission([]byte(body))
	if err != nil {
		t.Fatalf("decodeSubmission(%s) = %v", body, err)
	}
	return in
}

func TestDecodeSubmission_WellFormed(t *testing.T) {
	in := mustDecode(t, `{"tasks":[{"id":"A","payload":{"url":"x"}},{"id":"B","prerequisites":["A"]}]}`)
	want := workflow.NewWorkflow{Tasks: []workflow.NewTask{
		{TaskDefinition: workflow.TaskDefinition{ID: "A"}, Payload: json.RawMessage(`{"url":"x"}`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "B", Prerequisites: []string{"A"}}},
	}}
	if !reflect.DeepEqual(in, want) {
		t.Errorf("decodeSubmission() = %+v, want %+v", in, want)
	}
}

func TestDecodeSubmission_PayloadKeptByteExact(t *testing.T) {
	in := mustDecode(t, "{\"tasks\":[{\"id\":\"A\",\"payload\":  \n {\"b\" : [1,  2],\n\"a\":\"\\u00e9\"}  \n}]}")
	if got, want := string(in.Tasks[0].Payload), "{\"b\" : [1,  2],\n\"a\":\"\\u00e9\"}"; got != want {
		t.Errorf("payload = %q, want %q", got, want)
	}
}

func TestDecodeSubmission_PayloadForms(t *testing.T) {
	absent := mustDecode(t, `{"tasks":[{"id":"A"}]}`)
	if absent.Tasks[0].Payload != nil {
		t.Errorf("absent payload = %q, want nil", absent.Tasks[0].Payload)
	}
	for _, p := range []string{`null`, `42`, `"s"`, `true`, `[1,{"a":2}]`} {
		in := mustDecode(t, `{"tasks":[{"id":"A","payload":`+p+`}]}`)
		if got := string(in.Tasks[0].Payload); got != p {
			t.Errorf("payload %s decoded as %q, want the same bytes", p, got)
		}
	}
}

func TestDecodeSubmission_NoPrerequisites(t *testing.T) {
	for _, body := range []string{`{"tasks":[{"id":"A","prerequisites":null}]}`, `{"tasks":[{"id":"A"}]}`} {
		in := mustDecode(t, body)
		if len(in.Tasks[0].Prerequisites) != 0 {
			t.Errorf("%s: prerequisites = %v, want none", body, in.Tasks[0].Prerequisites)
		}
	}
}

func TestDecodeSubmission_EmptyTasks(t *testing.T) {
	in := mustDecode(t, `{"tasks":[]}`)
	if len(in.Tasks) != 0 {
		t.Errorf("tasks = %v, want none", in.Tasks)
	}
}

// --- US-3: malformed requests ---

// assertRequestError checks that err is a *requestError whose message is exactly want and
// never Go's encoding/json text.
func assertRequestError(t *testing.T, err error, want string) {
	t.Helper()
	var reqErr *requestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("err = %v (%T), want a *requestError", err, err)
	}
	msg := reqErr.Error()
	if msg != want {
		t.Errorf("message = %q, want %q", msg, want)
	}
	for _, goText := range []string{"invalid character", "looking for", "unexpected end", "json:", "offset"} {
		if strings.Contains(msg, goText) {
			t.Errorf("message %q forwards encoding/json text %q", msg, goText)
		}
	}
}

func TestParseIdempotencyKey_Rejected(t *testing.T) {
	const (
		required  = "Idempotency-Key header is required"
		once      = "Idempotency-Key header must appear once"
		canonical = "Idempotency-Key header must be a UUID in the 36-character hyphenated form"
	)
	tests := []struct {
		name string
		vals []string
		want string
	}{
		{name: "none", vals: nil, want: required},
		{name: "two values", vals: []string{validKey, validKey}, want: once},
		{name: "comma-joined", vals: []string{validKey + ", " + validKey}, want: canonical},
		{name: "braces", vals: []string{"{" + validKey + "}"}, want: canonical},
		{name: "urn prefix", vals: []string{"urn:uuid:" + validKey}, want: canonical},
		{name: "no hyphens", vals: []string{strings.ReplaceAll(validKey, "-", "")}, want: canonical},
		{name: "space inside", vals: []string{"123e4567-e89b-42d3-a456-42661417400 "}, want: canonical},
		{name: "space at a hyphen", vals: []string{"123e4567-e89b-42d3-a456 426614174000"}, want: canonical},
		{name: "35 characters", vals: []string{validKey[:35]}, want: canonical},
		{name: "37 characters", vals: []string{validKey + "0"}, want: canonical},
		{name: "non-hex letter", vals: []string{"123e4567-e89b-42d3-a456-42661417400g"}, want: canonical},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, err := parseIdempotencyKey(tt.vals)
			if err == nil {
				t.Fatalf("parseIdempotencyKey(%q) = %q, want an error", tt.vals, key)
			}
			assertRequestError(t, err, tt.want)
		})
	}
}

func TestDecodeSubmission_MalformedBodies(t *testing.T) {
	tests := []struct {
		name, body, want string
	}{
		{name: "empty", body: ``, want: "request body is empty"},
		{name: "not JSON", body: `tasks please`, want: "request body is not valid JSON"},
		{name: "truncated object", body: `{"tasks":[`, want: "request body is not valid JSON"},
		{name: "top-level array", body: `[{"tasks":[]}]`, want: "request body must be a JSON object"},
		{name: "top-level scalar", body: `"tasks"`, want: "request body must be a JSON object"},
		{name: "trailing object", body: `{"tasks":[{"id":"A"}]}{"tasks":[]}`, want: "request body has data after the top-level JSON object"},
		{name: "trailing garbage", body: `{"tasks":[{"id":"A"}]} x`, want: "request body has data after the top-level JSON object"},
		{name: "tasks omitted", body: `{}`, want: `field "tasks" is required`},
		{name: "tasks null", body: `{"tasks":null}`, want: `field "tasks" must be an array`},
		{name: "tasks object", body: `{"tasks":{}}`, want: `field "tasks" must be an array`},
		{name: "null element", body: `{"tasks":[null]}`, want: "task at index 0 must be a JSON object"},
		{name: "string element", body: `{"tasks":[{"id":"A"},"B"]}`, want: "task at index 1 must be a JSON object"},
		{name: "id missing", body: `{"tasks":[{"payload":{}}]}`, want: `task at index 0: field "id" is required`},
		{name: "id empty", body: `{"tasks":[{"id":""}]}`, want: `task at index 0: field "id" must not be empty`},
		{name: "id number", body: `{"tasks":[{"id":5}]}`, want: `task at index 0: field "id" must be a string`},
		{name: "id null", body: `{"tasks":[{"id":null}]}`, want: `task at index 0: field "id" must be a string`},
		{name: "id array", body: `{"tasks":[{"id":["a"]}]}`, want: `task at index 0: field "id" must be a string`},
		{name: "prerequisites string", body: `{"tasks":[{"id":"A","prerequisites":"a"}]}`, want: `task at index 0: field "prerequisites" must be an array of strings`},
		{name: "prerequisites number entry", body: `{"tasks":[{"id":"A","prerequisites":[5]}]}`, want: `task at index 0: field "prerequisites" must be an array of strings`},
		{name: "prerequisites null entry", body: `{"tasks":[{"id":"A","prerequisites":[null]}]}`, want: `task at index 0: field "prerequisites" must be an array of strings`},
		// FR-004 unknown fields, compared case-sensitively.
		{name: "task name", body: `{"tasks":[{"id":"A","name":"load-test"}]}`, want: `unknown field "name" in task at index 0`},
		{name: "task prerequisite", body: `{"tasks":[{"id":"A","prerequisite":[]}]}`, want: `unknown field "prerequisite" in task at index 0`},
		{name: "top-level workflow", body: `{"tasks":[{"id":"A"}],"workflow":{}}`, want: `unknown field "workflow"`},
		{name: "task ID", body: `{"tasks":[{"ID":"A"}]}`, want: `unknown field "ID" in task at index 0`},
		{name: "task Prerequisites", body: `{"tasks":[{"id":"A","Prerequisites":[]}]}`, want: `unknown field "Prerequisites" in task at index 0`},
		{name: "top-level Tasks", body: `{"Tasks":[]}`, want: `unknown field "Tasks"`},
		// Repeated names.
		{name: "repeated tasks", body: `{"tasks":[],"tasks":[{"id":"A"}]}`, want: `repeated field "tasks"`},
		{name: "repeated id", body: `{"tasks":[{"id":"A","id":"B"}]}`, want: `repeated field "id" in task at index 0`},
		// Raw invalid UTF-8.
		{name: "invalid UTF-8 in id", body: "{\"tasks\":[{\"id\":\"a\xffb\"}]}", want: "request body is not valid UTF-8"},
		{name: "invalid UTF-8 in payload", body: "{\"tasks\":[{\"id\":\"A\",\"payload\":\"a\xffb\"}]}", want: "request body is not valid UTF-8"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in, err := decodeSubmission([]byte(tt.body))
			if err == nil {
				t.Fatalf("decodeSubmission(%q) = %+v, want an error", tt.body, in)
			}
			assertRequestError(t, err, tt.want)
		})
	}
}

func TestDecodeSubmission_RepeatedNameInsidePayloadAccepted(t *testing.T) {
	in := mustDecode(t, `{"tasks":[{"id":"A","payload":{"a":1,"a":2}}]}`)
	if got := string(in.Tasks[0].Payload); got != `{"a":1,"a":2}` {
		t.Errorf("payload = %q", got)
	}
}

// surrogateCases is the research R-04 boundary table, as JSON string literals.
var surrogateCases = []struct {
	name, lit string
	accepted  bool
}{
	{name: "valid pair", lit: `"\ud83d\ude00"`, accepted: true},
	{name: "valid pair upper case", lit: `"\uD83D\uDE00"`, accepted: true},
	{name: "valid pair mixed case", lit: `"\uD83d\uDe00"`, accepted: true},
	{name: "lone high at end", lit: `"x\ud800"`},
	{name: "lone high then raw char", lit: `"\ud800x"`},
	{name: "lone high then newline escape", lit: `"\ud800\n"`},
	{name: "lone low", lit: `"\udc00"`},
	{name: "reversed pair", lit: `"\ude00\ud83d"`},
	{name: "two highs then a low", lit: `"\ud800\uD800\udc00"`},
	{name: "high then A escape", lit: `"\ud800\u0041"`},
	{name: "escaped backslash then text", lit: `"\\ud800"`, accepted: true},
	{name: "escaped backslash then lone high", lit: `"\\\ud800"`},
	{name: "replacement escape", lit: `"\ufffd"`, accepted: true},
	{name: "raw replacement character", lit: "\"\xEF\xBF\xBD\"", accepted: true},
	{name: "top of range pair", lit: `"\udbff\udfff"`, accepted: true},
	{name: "bottom of range pair", lit: `"\ud800\udc00"`, accepted: true},
	{name: "just below the range", lit: `"\ud7ff"`, accepted: true},
	{name: "just above the range", lit: `"\ue000"`, accepted: true},
	{name: "lone top high", lit: `"\udbff"`},
	{name: "lone top low", lit: `"\udfff"`},
}

func TestDecodeSubmission_SurrogatesInID(t *testing.T) {
	for _, tt := range surrogateCases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSubmission([]byte(`{"tasks":[{"id":` + tt.lit + `}]}`))
			if tt.accepted {
				if err != nil {
					t.Errorf("id %s rejected: %v", tt.lit, err)
				}
				return
			}
			assertRequestError(t, err, `task at index 0: field "id" contains an unpaired UTF-16 surrogate escape`)
		})
	}
}

func TestDecodeSubmission_SurrogatesInPrerequisites(t *testing.T) {
	for _, tt := range surrogateCases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSubmission([]byte(`{"tasks":[{"id":"A","prerequisites":["B",` + tt.lit + `]}]}`))
			if tt.accepted {
				if err != nil {
					t.Errorf("prerequisite %s rejected: %v", tt.lit, err)
				}
				return
			}
			assertRequestError(t, err, `task at index 0: field "prerequisites" entry at index 1 contains an unpaired UTF-16 surrogate escape`)
		})
	}
}

func TestDecodeSubmission_SurrogateInPayloadAccepted(t *testing.T) {
	in := mustDecode(t, `{"tasks":[{"id":"A","payload":{"s":"\ud800"}}]}`)
	if got := string(in.Tasks[0].Payload); got != `{"s":"\ud800"}` {
		t.Errorf("payload = %q", got)
	}
}

func nested(depth int, inner string) string {
	return strings.Repeat("[", depth) + inner + strings.Repeat("]", depth)
}

func TestDecodeSubmission_PayloadDepth(t *testing.T) {
	const depthMsg = "task at index 0: payload is nested more than 10000 levels deep, counted from the top-level object"
	tests := []struct {
		name, payload, want string // want "" means accepted
	}{
		{name: "depth 0", payload: `1`},
		{name: "depth 9,997", payload: nested(9_997, "")},
		{name: "depth 9,998", payload: nested(9_998, ""), want: depthMsg},
		{name: "depth 10,001", payload: nested(10_001, ""), want: depthMsg},
		{name: "depth 9,997 with brackets in a string", payload: nested(9_997, `"[[["`)},
		{name: "depth 9,998 with brackets in a string", payload: nested(9_998, `"[[["`), want: depthMsg},
		{name: "depth 5 with brackets only in a string", payload: nested(5, `"[[[[[[[[[[[["`)},
		{name: "escaped quote in a string", payload: nested(2, `"a\"[[["`)},
		{name: "truncated", payload: `[[1]`, want: "task at index 0: payload is not valid JSON"},
		{name: "depth 9,998 and malformed", payload: strings.Repeat("[", 9_998) + "}", want: depthMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in, err := decodeSubmission([]byte(`{"tasks":[{"id":"A","payload":` + tt.payload + `}]}`))
			if tt.want == "" {
				if err != nil {
					t.Fatalf("decodeSubmission() = %v, want accepted", err)
				}
				if got := string(in.Tasks[0].Payload); got != tt.payload {
					t.Errorf("payload not kept byte-exact")
				}
				return
			}
			assertRequestError(t, err, tt.want)
		})
	}
}

func TestDecodeSubmission_PayloadErrorNamesTaskIndex(t *testing.T) {
	_, err := decodeSubmission([]byte(`{"tasks":[{"id":"A"},{"id":"B","payload":{"secret":}}]}`))
	assertRequestError(t, err, "task at index 1: payload is not valid JSON")
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("message %q echoes payload content", err)
	}
}

// TestParseCanonicalUUID pins the single UUID rule shared by the Idempotency-Key header and the
// Workflow identifier path segment (S-11 FR-004).
func TestParseCanonicalUUID(t *testing.T) {
	upper := strings.ToUpper(validKey)
	mixed := "123E4567-e89b-42D3-a456-426614174000"
	tests := []struct {
		name   string
		in     string
		want   string
		wantOK bool
	}{
		{name: "lowercase", in: validKey, want: validKey, wantOK: true},
		{name: "uppercase", in: upper, want: validKey, wantOK: true},
		{name: "mixed case", in: mixed, want: validKey, wantOK: true},
		{name: "empty", in: ""},
		{name: "abc", in: "abc"},
		{name: "no hyphens", in: strings.ReplaceAll(validKey, "-", "")},
		{name: "braced", in: "{" + validKey + "}"},
		{name: "urn prefix", in: "urn:uuid:" + validKey},
		{name: "37 characters", in: validKey + "0"},
		{name: "35 characters", in: validKey[:35]},
		{name: "hyphen at wrong offset", in: "123e456-7e89b-42d3-a456-426614174000"},
		{name: "non-hex letter", in: "g23e4567-e89b-42d3-a456-426614174000"},
		{name: "decoded %2F", in: "a/b"},
		{name: "decoded %20", in: "123e4567-e89b-42d3-a456 426614174000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseCanonicalUUID(tt.in)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("parseCanonicalUUID(%q) = (%q, %v), want (%q, %v)", tt.in, got, ok, tt.want, tt.wantOK)
			}
		})
	}
}
