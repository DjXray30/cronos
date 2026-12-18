package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"cronos/internal/workflow"
)

// SubmitWorkflowRequest documents the POST /api/v1/workflows body for the generated API
// contract. Requests are never decoded into it: decodeSubmission does that, enforcing rules
// struct tags can't express (exact-case names, no repeated names, no invalid UTF-8).
// Keep the two in step when the wire format changes.
type SubmitWorkflowRequest struct {
	// Required. The Workflow's Tasks, at least one.
	Tasks []TaskRequest `json:"tasks"`
}

// TaskRequest documents one Task of a SubmitWorkflowRequest for the API contract; decodeSubmission
// does the real decoding. ID is the Client's name for the Task: required, non-empty and unique
// within the submission, and returned as name beside a generated id. Payload is optional and may
// be any JSON value, not only an object: absent stores {}, null stores null. Its swaggertype key
// is read only by swag, which can't describe json.RawMessage otherwise. Prerequisites, null or
// omitted for none, lists the IDs of Tasks in the same submission that must succeed first.
type TaskRequest struct {
	// Required. The Client's name for the Task: any non-empty string, unique within this submission
	// and not necessarily a UUID. Prerequisites refer to it, and responses return it as name.
	ID string `json:"id"`
	// Optional. The Task's input: any JSON value (object, array, string, number, boolean or null).
	// When absent, {} is stored; an explicit null is stored as null.
	Payload json.RawMessage `json:"payload,omitempty" swaggertype:"object"`
	// Optional. The ids, as given in this submission, of the Tasks that must succeed before this
	// Task can run. Null, omitted or empty means none; unknown ids and cycles are rejected.
	Prerequisites []string `json:"prerequisites,omitempty"`
}

// Limits of the request body.
const (
	// maxBodyNestingDepth is the deepest object/array nesting a body may have, counting the
	// top-level object as level 1. Deeper bodies are rejected as malformed. Only payloads can nest
	// freely, so the limit is enforced on them, through maxPayloadDepth.
	maxBodyNestingDepth = 10_000
	// envelopeDepth is the number of levels around every payload: the top-level object, the tasks
	// array and the Task object.
	envelopeDepth = 3
	// maxPayloadDepth is the deepest a payload may nest by itself (9,997), so that envelope plus
	// payload stays within maxBodyNestingDepth. It is checked separately because encoding/json's own
	// 10,000-level limit counts from the start of each decoded value, not from the body root.
	maxPayloadDepth = maxBodyNestingDepth - envelopeDepth
)

// uuidTextLength is the length of a UUID in the hyphenated 8-4-4-4-12 form: 32 hex digits and
// 4 hyphens.
const uuidTextLength = 36

// uuidHyphenOffsets are the byte offsets of the hyphens in the 8-4-4-4-12 form; every other byte
// must be a hex digit. Keep them ascending: parseCanonicalUUID walks them with a single index.
var uuidHyphenOffsets = [...]int{8, 13, 18, 23}

const (
	// highSurrogateMin is the first UTF-16 high (leading) surrogate. A \u escape from here to
	// highSurrogateMax is valid only when a low surrogate escape immediately follows it.
	highSurrogateMin = 0xD800
	// highSurrogateMax is the last UTF-16 high surrogate.
	highSurrogateMax = 0xDBFF
	// lowSurrogateMin is the first UTF-16 low (trailing) surrogate. A \u escape from here to
	// lowSurrogateMax is valid only right after a high surrogate escape.
	lowSurrogateMin = 0xDC00
	// lowSurrogateMax is the last UTF-16 low surrogate, and the end of the surrogate range.
	lowSurrogateMax = 0xDFFF
	// unicodeEscapeLen is the length of a \uXXXX escape in bytes: backslash, 'u' and 4 hex digits.
	unicodeEscapeLen = 6
	// hexDigitCount is the number of hex digits in a \uXXXX escape.
	hexDigitCount = 4
	// hexBase is the radix of the digits in a \uXXXX escape.
	hexBase = 16
	// hexLetterOffset is the value of hex digit 'a' or 'A'; 'b' is one more, and so on.
	hexLetterOffset = 10
)

const (
	// fieldTasks names the required tasks array, the only member allowed in the top-level object.
	// Names are compared byte for byte, so "Tasks" is an unknown field.
	fieldTasks = "tasks"
	// fieldID names a Task's required identifier. It is the Client's name for the Task, stored as
	// tasks.name; the Datastore generates the Task's own ID.
	fieldID = "id"
	// fieldPayload names a Task's optional payload, which may be any JSON value. Repeated member
	// names are rejected only in the envelope, never inside a payload.
	fieldPayload = "payload"
	// fieldPrerequisites names a Task's optional list of prerequisite Task IDs.
	fieldPrerequisites = "prerequisites"
)

// requestError is a request rejected before the service is called; the handler sends Error()
// as the 400 or 413 message. Its text is built from fixed phrases, indices and %q-quoted member
// names (capped by the handler), never from values, payloads or encoding/json errors, so it is
// safe to return. field, when set, scopes the message, for example "task at index 2".
type requestError struct {
	field  string
	reason string
}

// Error returns reason, prefixed with "field: " when field is set.
func (e *requestError) Error() string {
	if e.field == "" {
		return e.reason
	}
	return e.field + ": " + e.reason
}

// Messages for header and envelope failures, and the errors that carry them. They state the rule
// broken, never the input: every syntax error becomes msgBodyNotJSON because encoding/json's error
// text can quote body bytes.
const (
	msgBodyEmpty       = "request body is empty"
	msgBodyNotUTF8     = "request body is not valid UTF-8"
	msgBodyNotJSON     = "request body is not valid JSON"
	msgBodyNotObject   = "request body must be a JSON object"
	msgBodyTrailing    = "request body has data after the top-level JSON object"
	msgTasksMissing    = `field "tasks" is required`
	msgTasksNotArray   = `field "tasks" must be an array`
	msgKeyMissing      = "Idempotency-Key header is required"
	msgKeyRepeated     = "Idempotency-Key header must appear once"
	msgKeyNotCanonical = "Idempotency-Key header must be a UUID in the 36-character hyphenated form"
)

var (
	errBodyEmpty       = &requestError{reason: msgBodyEmpty}
	errBodyNotUTF8     = &requestError{reason: msgBodyNotUTF8}
	errBodyNotJSON     = &requestError{reason: msgBodyNotJSON}
	errBodyNotObject   = &requestError{reason: msgBodyNotObject}
	errBodyTrailing    = &requestError{reason: msgBodyTrailing}
	errTasksMissing    = &requestError{reason: msgTasksMissing}
	errTasksNotArray   = &requestError{reason: msgTasksNotArray}
	errKeyMissing      = &requestError{reason: msgKeyMissing}
	errKeyRepeated     = &requestError{reason: msgKeyRepeated}
	errKeyNotCanonical = &requestError{reason: msgKeyNotCanonical}
)

// parseIdempotencyKey checks that vals (all Idempotency-Key header values) holds exactly one UUID
// in the 36-character hyphenated form, in any case and of any version, the nil UUID included.
// It returns the key lowercased, so keys differing only in case are the same key.
// The format is checked here because PostgreSQL's uuid input accepts looser forms (braces,
// missing hyphens). A comma-separated list on one header line counts as one malformed value.
func parseIdempotencyKey(vals []string) (string, *requestError) {
	switch len(vals) {
	case 0:
		return "", errKeyMissing
	case 1:
	default:
		return "", errKeyRepeated
	}
	key, ok := parseCanonicalUUID(vals[0])
	if !ok {
		return "", errKeyNotCanonical
	}
	return key, nil
}

// parseCanonicalUUID reports whether s is a UUID in the 36-character 8-4-4-4-12 hex form, in any
// case and of any version, and returns it lowercased. It is the one rule for both the
// Idempotency-Key header and the {id} path segment, so every Location a submission returns is a
// valid address. It refuses looser spellings PostgreSQL would accept (braces, no hyphens, a
// urn:uuid: prefix), and catches malformed values before the Datastore reports them as failures.
func parseCanonicalUUID(s string) (string, bool) {
	if len(s) != uuidTextLength {
		return "", false
	}
	next := 0
	for i := range len(s) {
		if next < len(uuidHyphenOffsets) && i == uuidHyphenOffsets[next] {
			if s[i] != '-' {
				return "", false
			}
			next++
			continue
		}
		if _, ok := hexValue(s[i]); !ok {
			return "", false
		}
	}
	return strings.ToLower(s), true
}

// decodeSubmission strictly decodes body into a NewWorkflow; the caller sets IdempotencyKey.
// It rejects an empty body and what encoding/json would let through: invalid UTF-8 (checked
// first, since the decoder silently replaces it with U+FFFD), unknown, case-variant or repeated
// member names, unpaired surrogate escapes in ids and prerequisites, payloads nested too deep,
// and data after the top-level object. Tasks keep submission order and payloads their exact
// bytes. Numbers are read as json.Number, so an out-of-range number where a string or array
// belongs is reported as the wrong type, not as invalid JSON.
//
// It checks well-formedness only: graph, size and storability are checked later by the service,
// and only for a new key. Every error is a *requestError.
func decodeSubmission(body []byte) (workflow.NewWorkflow, error) {
	if len(body) == 0 {
		return workflow.NewWorkflow{}, errBodyEmpty
	}
	if !utf8.Valid(body) {
		return workflow.NewWorkflow{}, errBodyNotUTF8
	}
	w := &walker{body: body, dec: json.NewDecoder(bytes.NewReader(body))}
	w.dec.UseNumber()

	tasks, err := w.decodeTopLevel()
	if err != nil {
		return workflow.NewWorkflow{}, err
	}
	if _, err := w.dec.Token(); !errors.Is(err, io.EOF) {
		return workflow.NewWorkflow{}, errBodyTrailing
	}
	return workflow.NewWorkflow{Tasks: tasks}, nil
}

// walker decodes one request body. It keeps the raw body beside the decoder so a string literal
// can be sliced out by offset and checked for surrogate escapes the decoder has already turned
// into U+FFFD, and so a payload's depth can be counted before it is decoded.
type walker struct {
	body []byte
	dec  *json.Decoder
}

// token returns the next token. Any decoder error becomes errBodyNotJSON, so encoding/json's
// messages, which can quote body bytes, never reach the Client.
func (w *walker) token() (json.Token, error) {
	tok, err := w.dec.Token()
	if err != nil {
		return nil, errBodyNotJSON
	}
	return tok, nil
}

// memberName reads the next member name and rejects one already in seen, where encoding/json
// would silently keep the last value. seen belongs to one object; scope is appended to the
// message to say which ("" at the top level).
func (w *walker) memberName(seen map[string]bool, scope string) (string, error) {
	tok, err := w.token()
	if err != nil {
		return "", err
	}
	name, ok := tok.(string)
	if !ok {
		return "", errBodyNotJSON
	}
	if seen[name] {
		return "", &requestError{reason: fmt.Sprintf("repeated field %q%s", name, scope)}
	}
	seen[name] = true
	return name, nil
}

// endObject consumes the closing '}' or ']' once a More loop has ended; it serves arrays too.
// The decoder only yields the matching delimiter here, so only an error needs checking.
func (w *walker) endObject() error {
	_, err := w.token()
	return err
}

// decodeTopLevel decodes the top-level object, whose only member must be "tasks". It stops at
// the closing '}'; decodeSubmission checks for trailing data.
func (w *walker) decodeTopLevel() ([]workflow.NewTask, error) {
	tok, err := w.token()
	if err != nil {
		return nil, err
	}
	if tok != json.Delim('{') {
		return nil, errBodyNotObject
	}
	var tasks []workflow.NewTask
	seen := map[string]bool{}
	for w.dec.More() {
		name, err := w.memberName(seen, "")
		if err != nil {
			return nil, err
		}
		if name != fieldTasks {
			return nil, &requestError{reason: fmt.Sprintf("unknown field %q", name)}
		}
		if tasks, err = w.decodeTasks(); err != nil {
			return nil, err
		}
	}
	if err := w.endObject(); err != nil {
		return nil, err
	}
	if !seen[fieldTasks] {
		return nil, errTasksMissing
	}
	return tasks, nil
}

// decodeTasks decodes the tasks array in order; null or any other non-array is malformed.
// An empty array is well-formed here: graph validation rejects it, and only for a new key, so a
// retry with a stored key still gets 200.
func (w *walker) decodeTasks() ([]workflow.NewTask, error) {
	tok, err := w.token()
	if err != nil {
		return nil, err
	}
	if tok != json.Delim('[') {
		return nil, errTasksNotArray
	}
	tasks := []workflow.NewTask{}
	for w.dec.More() {
		t, err := w.decodeTask(len(tasks))
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, w.endObject()
}

// decodeTask decodes the Task at index. Only id, payload and prerequisites are allowed, each
// once, and id is required. Messages name the Task by index, since its id may be missing, of the
// wrong type or huge. An absent payload stays nil, which is stored as {}; an explicit null is
// kept as "null".
func (w *walker) decodeTask(index int) (workflow.NewTask, error) {
	scope := fmt.Sprintf("task at index %d", index)
	tok, err := w.token()
	if err != nil {
		return workflow.NewTask{}, err
	}
	if tok != json.Delim('{') {
		return workflow.NewTask{}, &requestError{reason: scope + " must be a JSON object"}
	}
	var t workflow.NewTask
	seen := map[string]bool{}
	for w.dec.More() {
		name, err := w.memberName(seen, " in "+scope)
		if err != nil {
			return workflow.NewTask{}, err
		}
		switch name {
		case fieldID:
			t.ID, err = w.decodeID(scope)
		case fieldPayload:
			t.Payload, err = w.decodePayload(scope)
		case fieldPrerequisites:
			t.Prerequisites, err = w.decodePrerequisites(scope)
		default:
			err = &requestError{reason: fmt.Sprintf("unknown field %q in %s", name, scope)}
		}
		if err != nil {
			return workflow.NewTask{}, err
		}
	}
	if err := w.endObject(); err != nil {
		return workflow.NewTask{}, err
	}
	if !seen[fieldID] {
		return workflow.NewTask{}, &requestError{field: scope, reason: `field "id" is required`}
	}
	return t, nil
}

// decodeID decodes a Task id: a non-empty string with no unpaired surrogate escape, which the
// decoder would turn into U+FFFD, silently changing the id. Uniqueness, length and \u0000 are
// checked later by the service, only for a new key.
func (w *walker) decodeID(scope string) (string, error) {
	s, ok, unpaired, err := w.stringLiteral()
	switch {
	case err != nil:
		return "", err
	case !ok:
		return "", &requestError{field: scope, reason: `field "id" must be a string`}
	case unpaired:
		return "", &requestError{field: scope, reason: `field "id" contains an unpaired UTF-16 surrogate escape`}
	case s == "":
		return "", &requestError{field: scope, reason: `field "id" must not be empty`}
	}
	return s, nil
}

// decodePrerequisites decodes null (no prerequisites) or an array of strings, rejecting a null or
// non-string entry and an entry with an unpaired surrogate escape, which it names by index.
// Unknown or repeated names are graph errors, found later for a new key.
func (w *walker) decodePrerequisites(scope string) ([]string, error) {
	wrongType := &requestError{field: scope, reason: `field "prerequisites" must be an array of strings`}
	tok, err := w.token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		return nil, nil
	}
	if tok != json.Delim('[') {
		return nil, wrongType
	}
	prereqs := []string{}
	for w.dec.More() {
		s, ok, unpaired, err := w.stringLiteral()
		switch {
		case err != nil:
			return nil, err
		case !ok:
			return nil, wrongType
		case unpaired:
			return nil, &requestError{field: scope, reason: fmt.Sprintf(
				`field "prerequisites" entry at index %d contains an unpaired UTF-16 surrogate escape`, len(prereqs))}
		}
		prereqs = append(prereqs, s)
	}
	return prereqs, w.endObject()
}

// stringLiteral reads the next value. ok reports whether it is a string; only then is its raw
// literal sliced from the body and checked, and unpaired reports an unpaired surrogate escape.
// The decoded string can't show this: \ud800 and a real U+FFFD decode the same.
// The offset before the token may include whitespace, ':', ',' or '[', so the slice starts at the
// first '"'. Other tokens are never sliced, since their range may hold no quote.
func (w *walker) stringLiteral() (s string, ok, unpaired bool, err error) {
	start := w.dec.InputOffset()
	tok, err := w.token()
	if err != nil {
		return "", false, false, err
	}
	s, ok = tok.(string)
	if !ok {
		return "", false, false, nil
	}
	lit := w.body[start:w.dec.InputOffset()]
	lit = lit[bytes.IndexByte(lit, '"'):]
	return s, true, hasUnpairedSurrogateEscape(lit), nil
}

// decodePayload returns a Task's payload as its exact bytes, whose length is what the service's
// size limit measures. Depth is counted on the raw bytes before decoding, because encoding/json's
// own limit counts from the payload rather than the body root; this also gives a payload that is
// both too deep and malformed the depth message. Decode errors get a fixed message. Surrogates,
// \u0000 and number ranges inside payloads are left to the service's storability check.
func (w *walker) decodePayload(scope string) (json.RawMessage, error) {
	start := w.dec.InputOffset()
	if payloadDepthExceeds(w.body[start:], maxPayloadDepth) {
		return nil, &requestError{field: scope, reason: fmt.Sprintf(
			"payload is nested more than %d levels deep, counted from the top-level object", maxBodyNestingDepth)}
	}
	var raw json.RawMessage
	if err := w.dec.Decode(&raw); err != nil {
		return nil, &requestError{field: scope, reason: "payload is not valid JSON"}
	}
	return raw, nil
}

// hasUnpairedSurrogateEscape reports whether the JSON string literal lit, quotes included, has a
// \u escape in D800–DFFF that is not a high surrogate immediately followed by a low one.
// Two-character escapes are skipped whole, so \\ud800 is a backslash followed by text.
// lit must be a literal the decoder accepted, so escapes are not bounds-checked. Raw bytes need
// no check: valid UTF-8 cannot encode a surrogate.
func hasUnpairedSurrogateEscape(lit []byte) bool {
	end := len(lit) - 1 // the closing quote
	for i := 1; i < end; {
		if lit[i] != '\\' {
			i++
			continue
		}
		if lit[i+1] != 'u' {
			i += 2 // a two-character escape, including \\
			continue
		}
		r := escapeValue(lit[i:])
		switch {
		case r >= lowSurrogateMin && r <= lowSurrogateMax:
			return true
		case r >= highSurrogateMin && r <= highSurrogateMax:
			next := i + unicodeEscapeLen
			if next+unicodeEscapeLen > end || lit[next] != '\\' || lit[next+1] != 'u' {
				return true
			}
			if low := escapeValue(lit[next:]); low < lowSurrogateMin || low > lowSurrogateMax {
				return true
			}
			i = next + unicodeEscapeLen
		default:
			i += unicodeEscapeLen
		}
	}
	return false
}

// escapeValue returns the UTF-16 code unit of the \uXXXX escape at the start of p. p must hold a
// valid escape: bad digits are not reported.
func escapeValue(p []byte) rune {
	var r rune
	for _, c := range p[2 : 2+hexDigitCount] {
		d, _ := hexValue(c)
		r = r*hexBase + rune(d)
	}
	return r
}

// hexValue returns the value of the ASCII hex digit c, in either case, and false for any other
// byte. Idempotency-Key validation and escape decoding share it.
func hexValue(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + hexLetterOffset, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + hexLetterOffset, true
	default:
		return 0, false
	}
}

// payloadDepthExceeds reports whether the JSON value at the start of p nests more than limit
// levels deep. p may start with whitespace and the ':' after the member name. It counts brackets
// outside strings without parsing, so valid and malformed input get the same answer, and stops as
// soon as the limit is passed, the value closes or p ends; it never scans the rest of the body.
// A scalar has depth 0.
func payloadDepthExceeds(p []byte, limit int) bool {
	i := 0
	for i < len(p) && isSpaceOrColon(p[i]) {
		i++
	}
	if i == len(p) || (p[i] != '[' && p[i] != '{') {
		return false // a scalar has depth 0
	}
	depth := 0
	inString := false
	for ; i < len(p); i++ {
		c := p[i]
		if inString {
			switch c {
			case '\\':
				i++
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '[', '{':
			depth++
			if depth > limit {
				return true
			}
		case ']', '}':
			depth--
			if depth == 0 {
				return false
			}
		}
	}
	return false
}

func isSpaceOrColon(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ':'
}
