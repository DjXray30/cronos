package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// maxWebhookTries is the most tries one execution sends: the first plus up to 3 retries.
	maxWebhookTries = 4
	// firstWebhookRetryDelay is the nominal wait before retry 1. It doubles for each later retry, so
	// the nominal waits are 1 s, 2 s and 4 s before jitter.
	firstWebhookRetryDelay = time.Second
	// webhookTryTimeout bounds one try, from dial to the end of the body read. A try that hits it
	// while the heartbeat context is still live is a retryable network failure.
	webhookTryTimeout = 30 * time.Second
	// maxResponseBodyBytes (256 KiB) is the most response body a result keeps; a longer body is cut
	// here and marked truncated.
	maxResponseBodyBytes = 262_144
	// webhookDialTimeout bounds the TCP dial so an unreachable host fails early. It can only shorten a
	// try; webhookTryTimeout still bounds the whole try.
	webhookDialTimeout = 10 * time.Second
	// webhookTLSHandshakeTimeout bounds the TLS handshake so a stalled peer fails early. It can only
	// shorten a try; webhookTryTimeout still bounds the whole try.
	webhookTLSHandshakeTimeout = 10 * time.Second
	// lastServerErrorStatus closes the retried range 500-599. Any other non-2xx status, including one
	// above 599, is a Permanent Failure.
	lastServerErrorStatus = 599
	// maxPort is the highest port a webhook URL may name; the lowest is 1.
	maxPort = 65535
)

var (
	// errInvalidWebhookPayload is wrapped by every payload violation, as "invalid webhook payload:
	// <field>: <rule>". Both parts are fixed text, never payload content, which may be secret.
	errInvalidWebhookPayload = errors.New("invalid webhook payload")
	// errWebhookStatus is wrapped when a fully received non-2xx answer decides a failure, as "worker:
	// execution: webhook answered: HTTP <code>". Nothing else from the answer is included.
	errWebhookStatus = errors.New("worker: execution: webhook answered")
	// errWebhookNetwork is wrapped when the last try got no complete answer: a dial, write or read
	// failure, or the per-try timeout. An ended heartbeat context is errExecutionCancelled instead.
	errWebhookNetwork = errors.New("worker: execution: network failure")
	// errExecutionCancelled is wrapped by every Cancelled reason, beside a redactedCauseError, so
	// errors.Is also matches errLeaseLost or errHeartbeatFailed when one caused the cancellation.
	errExecutionCancelled = errors.New("worker: execution cancelled")
	// errNetworkDetailUnavailable is what withoutURL returns for a *url.Error with no inner error,
	// because that layer can't be kept without leaking the URL.
	errNetworkDetailUnavailable = errors.New("no error detail")
)

// webhookHeader is one payload header as written. A slice keeps them in payload order.
type webhookHeader struct{ name, value string }

// webhookDescription is a validated Task payload: the request its webhook sends. All of it is
// secret: the URL may hold credentials or tokens, and headers and body may hold anything. Never log
// it or put any of it in an error.
type webhookDescription struct {
	url     string
	method  string
	headers []webhookHeader
	// body is the payload's body member, sent byte for byte whatever its JSON type. hasBody is needed
	// because "body": null still sends null, while an absent body sends nothing.
	body    json.RawMessage
	hasBody bool
}

// executionOutcome classifies how one execution ended. Its values are the strings logged as the
// outcome attribute.
type executionOutcome string

const (
	// executionSucceeded: a try got a complete 2xx answer, or the payload was {} and nothing was sent.
	executionSucceeded executionOutcome = "success"
	// executionPermanentFailure: the payload is invalid, or the answer was 3xx, 4xx or outside
	// 200-599. Another try would get the same result, so none is sent.
	executionPermanentFailure executionOutcome = "permanent_failure"
	// executionTransientFailure: every try ended in a 5xx answer or a network failure. A later
	// database-level retry may still succeed.
	executionTransientFailure executionOutcome = "transient_failure"
	// executionCancelled: the heartbeat-derived context ended (Lease lost, renewal failed or drain
	// expired) before an answer decided the outcome. The Worker may no longer own the Task, so this
	// result must never be committed.
	executionCancelled executionOutcome = "cancelled"
)

// executionResult is one execution's report. statusCode, body and truncated describe the last try,
// and only if its answer was fully received; otherwise statusCode is 0 and body nil. body is capped
// at maxResponseBodyBytes. reason is nil only for Success and never contains the URL, request
// headers, request body or Lease token.
type executionResult struct {
	outcome    executionOutcome
	tries      int
	statusCode int
	body       []byte
	truncated  bool
	reason     error
}

// tryAnswer is one try before classification: a fully read answer (statusCode, body, truncated),
// err when no complete answer arrived, or notSent when the request could not be built.
type tryAnswer struct {
	statusCode int
	body       []byte
	truncated  bool
	err        error
	// notSent means the request could not be built, so nothing was sent. Payload validation should
	// make this unreachable.
	notSent bool
}

// redactedCauseError stands in for a cancellation cause, which may quote DATABASE_URL. Error
// returns only the redacted text and Unwrap only the matched heartbeat sentinels and ctx.Err(), so
// errors.Is still works but no formatting can print the raw cause.
type redactedCauseError struct {
	text   string
	causes []error
}

func (e *redactedCauseError) Error() string { return e.text }

func (e *redactedCauseError) Unwrap() []error { return e.causes }

// webhookSender sends an execution's tries and waits between them. Its fields are the test seams:
// transport, retry-wait timer, jitter source and per-try timeout.
type webhookSender struct {
	transport      http.RoundTripper
	newRetryTimer  func(time.Duration) timerSource
	randInt64N     func(n int64) int64
	withTryTimeout func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
}

// newWebhookSender returns the production sender: its own transport, real timers, math/rand jitter
// and context.WithTimeout as the per-try bound.
func newWebhookSender() webhookSender {
	return webhookSender{
		transport:     newWebhookTransport(),
		newRetryTimer: newStdTimer,
		// As in New, the #nosec is a precaution for CI's standalone gosec; golangci-lint's gosec doesn't
		// flag storing the function.
		randInt64N:     rand.Int64N, // #nosec G404 -- retry jitter needs no cryptographic randomness
		withTryTimeout: context.WithTimeout,
	}
}

// newWebhookTransport returns the transport every try uses. Tries call RoundTrip directly, not
// through http.Client, so redirects are never followed and a 3xx is the final answer. Keep-alives
// are off so no idle connection outlives an execution, and compression is off so the body is
// exactly the receiver's bytes.
func newWebhookTransport() *http.Transport {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: webhookDialTimeout}).DialContext,
		TLSHandshakeTimeout: webhookTLSHandshakeTimeout,
		DisableKeepAlives:   true,
		DisableCompression:  true,
	}
}

// idempotencyKey returns "<task id>_<attempt_count>". All tries of one execution share it, so a
// receiver can recognise retries; each claim increments attempt_count and so gets a new key.
func idempotencyKey(task claimedTask) string {
	return task.id + "_" + strconv.Itoa(task.attemptCount)
}

// execute runs task's webhook under ctx, the heartbeat-derived context, and classifies the result.
// An already-ended ctx is checked first, so it means Cancelled even for an invalid or empty
// payload. redact removes DATABASE_URL and its password from a cancellation cause. The Datastore is
// never touched.
func (s webhookSender) execute(ctx context.Context, task claimedTask, redact func(error) string) executionResult {
	if ctx.Err() != nil {
		return cancelledResult(ctx, 0, tryAnswer{}, redact)
	}
	desc, empty, err := parseWebhookDescription(task.payload)
	switch {
	case err != nil:
		return executionResult{outcome: executionPermanentFailure, reason: err}
	case empty:
		return executionResult{outcome: executionSucceeded}
	default:
		return s.deliver(ctx, desc, idempotencyKey(task), redact)
	}
}

// deliver sends up to maxWebhookTries tries of desc, waiting before each retry. last keeps the
// previous try's answer, so a cancellation during a wait still reports a fully received 5xx; after
// a network failure there is no answer to report.
func (s webhookSender) deliver(ctx context.Context, desc webhookDescription, key string, redact func(error) string) executionResult {
	var last tryAnswer
	for try := 1; ; try++ {
		if try > 1 && !s.waitBeforeRetry(ctx, try-1) {
			return cancelledResult(ctx, try-1, last, redact)
		}
		answer := s.sendTry(ctx, desc, key)
		// Check the heartbeat ctx, not the try's: a try that only hit its own timeout is a retryable
		// network failure, not a cancellation.
		if !answer.notSent && answer.err != nil && ctx.Err() != nil {
			return cancelledResult(ctx, try, tryAnswer{}, redact)
		}
		result, retry := classifyTry(try, answer)
		if !retry || try == maxWebhookTries {
			return result
		}
		last = answer
	}
}

// classifyTry returns the result try's answer would end the execution with, and whether it may be
// retried (a 5xx or a network failure). The caller decides whether any tries remain.
func classifyTry(try int, answer tryAnswer) (executionResult, bool) {
	code := answer.statusCode
	switch {
	case answer.notSent:
		return executionResult{
			outcome: executionPermanentFailure,
			tries:   try - 1,
			reason:  fmt.Errorf("%w: url: not an absolute http or https URL", errInvalidWebhookPayload),
		}, false
	case answer.err != nil:
		return executionResult{
			outcome: executionTransientFailure,
			tries:   try,
			reason:  fmt.Errorf("%w: %w", errWebhookNetwork, withoutURL(answer.err)),
		}, true
	}
	result := executionResult{tries: try, statusCode: code, body: answer.body, truncated: answer.truncated}
	switch {
	case code >= http.StatusOK && code < http.StatusMultipleChoices:
		result.outcome = executionSucceeded
		return result, false
	case code >= http.StatusInternalServerError && code <= lastServerErrorStatus:
		result.outcome = executionTransientFailure
		result.reason = fmt.Errorf("%w: HTTP %d", errWebhookStatus, code)
		return result, true
	default:
		result.outcome = executionPermanentFailure
		result.reason = fmt.Errorf("%w: HTTP %d", errWebhookStatus, code)
		return result, false
	}
}

// cancelledResult builds the Cancelled result after tries tries, keeping last's answer if it has
// one. The reason matches errExecutionCancelled, ctx.Err() and whichever of errLeaseLost and
// errHeartbeatFailed the context cause matches, but its text is only the redacted cause. The raw
// cause is left out of the chain, so no formatting of the reason can print it.
func cancelledResult(ctx context.Context, tries int, last tryAnswer, redact func(error) string) executionResult {
	cause := context.Cause(ctx)
	var causes []error
	if errors.Is(cause, errLeaseLost) {
		causes = append(causes, errLeaseLost)
	}
	if errors.Is(cause, errHeartbeatFailed) {
		causes = append(causes, errHeartbeatFailed)
	}
	causes = append(causes, ctx.Err())
	return executionResult{
		outcome:    executionCancelled,
		tries:      tries,
		statusCode: last.statusCode,
		body:       last.body,
		truncated:  last.truncated,
		reason:     fmt.Errorf("%w: %w", errExecutionCancelled, &redactedCauseError{text: redact(cause), causes: causes}),
	}
}

// sendTry sends one try under a child of ctx bounded by webhookTryTimeout and reads the body up to
// the cap. A body read failure makes the try a network failure and discards the status already
// received. The body is closed and the bound released on every path.
func (s webhookSender) sendTry(ctx context.Context, desc webhookDescription, key string) tryAnswer {
	tryCtx, release := s.withTryTimeout(ctx, webhookTryTimeout)
	defer release()
	req, err := newTryRequest(tryCtx, desc, key)
	if err != nil {
		return tryAnswer{notSent: true}
	}
	resp, err := s.transport.RoundTrip(req)
	if err != nil {
		return tryAnswer{err: err}
	}
	// The Close error is ignored: the answer is already read, and with keep-alives off no connection
	// goes back to a pool.
	defer resp.Body.Close()
	body, truncated, err := readAnswerBody(resp.Body)
	if err != nil {
		return tryAnswer{err: err}
	}
	return tryAnswer{statusCode: resp.StatusCode, body: body, truncated: truncated}
}

// newTryRequest builds a fresh request for one try. Header.Set canonicalises names, so a later Set
// replaces any case variant. Content-Type: application/json (only with a body) and Basic auth from
// URL user-info are defaults, added only when the payload sets no such header, not even an empty
// one. Idempotency-Key is set last, so exactly one is sent.
func newTryRequest(ctx context.Context, desc webhookDescription, key string) (*http.Request, error) {
	var body io.Reader = http.NoBody
	if desc.hasBody {
		body = bytes.NewReader(desc.body)
	}
	req, err := http.NewRequestWithContext(ctx, desc.method, desc.url, body)
	if err != nil {
		// Never log or return this: the library's text quotes the URL, which may hold credentials.
		return nil, fmt.Errorf("worker: execution: build request: %w", err)
	}
	for _, h := range desc.headers {
		req.Header.Set(h.name, h.value)
	}
	if desc.hasBody && len(req.Header.Values("Content-Type")) == 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if req.URL.User != nil && len(req.Header.Values("Authorization")) == 0 {
		password, _ := req.URL.User.Password()
		req.SetBasicAuth(req.URL.User.Username(), password)
	}
	req.Header.Set("Idempotency-Key", key)
	return req, nil
}

// readAnswerBody reads at most maxResponseBodyBytes. A read error before the cap is a network
// failure. At the cap it probes for one more byte; another byte, or any probe error but io.EOF,
// marks the body truncated.
func readAnswerBody(body io.Reader) (data []byte, truncated bool, err error) {
	data, err = io.ReadAll(io.LimitReader(body, maxResponseBodyBytes))
	if err != nil {
		return nil, false, fmt.Errorf("read body: %w", err)
	}
	if len(data) < maxResponseBodyBytes {
		return data, false, nil
	}
	// The probe error is not returned: the answer counts as received once the cap is read, so it
	// only decides truncated.
	var probe [1]byte
	n, probeErr := io.ReadFull(body, probe[:])
	return data, n == 1 || !errors.Is(probeErr, io.EOF), nil
}

// withoutURL strips every *url.Error layer from err, along with any wrapper above it, because those
// print the URL, which may carry credentials or tokens. A *url.Error with no inner error becomes
// errNetworkDetailUnavailable.
func withoutURL(err error) error {
	for {
		var urlErr *url.Error
		if !errors.As(err, &urlErr) {
			return err
		}
		if urlErr.Err == nil {
			return errNetworkDetailUnavailable
		}
		err = urlErr.Err
	}
}

// nominalWebhookRetryDelay returns the pre-jitter wait before retry n (1-based): 1 s, 2 s, 4 s.
func nominalWebhookRetryDelay(retry int) time.Duration {
	return firstWebhookRetryDelay << max(retry-1, 0)
}

// retryDelay draws the wait before retry n uniformly from [nominal/2, nominal], both ends included,
// so Workers retrying a recovering receiver don't hit it in lockstep.
func (s webhookSender) retryDelay(retry int) time.Duration {
	nominal := nominalWebhookRetryDelay(retry)
	half := nominal / 2
	return half + time.Duration(s.randInt64N(int64(nominal-half)+1))
}

// waitBeforeRetry waits retryDelay(retry) and reports whether to send the next try; it returns
// false as soon as ctx ends. ctx is checked again after the timer fires, because select picks at
// random when both cases are ready, and no try may follow a lost Lease. No timer is created once
// ctx has ended, and every timer created is stopped.
func (s webhookSender) waitBeforeRetry(ctx context.Context, retry int) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := s.newRetryTimer(s.retryDelay(retry))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
	}
	return ctx.Err() == nil
}

// payloadError returns "invalid webhook payload: <field>: <rule>". Callers pass fixed text only,
// never anything from the payload.
func payloadError(field, rule string) error {
	return fmt.Errorf("%w: %s: %s", errInvalidWebhookPayload, field, rule)
}

// parseWebhookDescription reads payload as a webhook description: a JSON object whose only members
// are url (required), method (default POST), headers and body, each at most once, names matched
// exactly. {} returns empty and no description. The first violation in document order is reported.
// Decoder errors are replaced with fixed text because they can quote the input.
func parseWebhookDescription(payload json.RawMessage) (desc webhookDescription, empty bool, err error) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	if tok, tokErr := dec.Token(); tokErr != nil || tok != json.Delim('{') {
		if tokErr != nil && !errors.Is(tokErr, io.EOF) {
			return webhookDescription{}, false, payloadError("payload", "malformed JSON")
		}
		return webhookDescription{}, false, payloadError("payload", "not a JSON object")
	}
	desc.method = http.MethodPost
	seen := make(map[string]bool)
	for dec.More() {
		name, raw, memberErr := nextMember(dec, seen)
		if memberErr != nil {
			return webhookDescription{}, false, memberErr
		}
		if readErr := desc.readMember(name, raw); readErr != nil {
			return webhookDescription{}, false, readErr
		}
	}
	if _, closeErr := dec.Token(); closeErr != nil {
		return webhookDescription{}, false, payloadError("payload", "malformed JSON")
	}
	if _, trailErr := dec.Token(); !errors.Is(trailErr, io.EOF) {
		return webhookDescription{}, false, payloadError("payload", "trailing data")
	}
	switch {
	case len(seen) == 0:
		return webhookDescription{}, true, nil
	case !seen["url"]:
		return webhookDescription{}, false, payloadError("url", "missing")
	default:
		return desc, false, nil
	}
}

// nextMember reads one top-level member and returns its name and raw value. The name must be url,
// method, headers or body, and not seen before; errors never quote it.
func nextMember(dec *json.Decoder, seen map[string]bool) (string, json.RawMessage, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", nil, payloadError("payload", "malformed JSON")
	}
	name, ok := tok.(string)
	if !ok { // unreachable: object keys are always string tokens
		return "", nil, payloadError("payload", "malformed JSON")
	}
	switch name {
	case "url", "method", "headers", "body":
	default:
		return "", nil, payloadError("payload", "unknown member")
	}
	if seen[name] {
		return "", nil, payloadError("payload", "duplicate member")
	}
	seen[name] = true
	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return "", nil, payloadError("payload", "malformed JSON")
	}
	return name, raw, nil
}

// readMember validates one known member's value and stores it in desc.
func (desc *webhookDescription) readMember(name string, raw json.RawMessage) error {
	var err error
	switch name {
	case "url":
		desc.url, err = readURLMember(raw)
	case "method":
		desc.method, err = readMethodMember(raw)
	case "headers":
		desc.headers, err = readHeadersMember(raw)
	default: // "body": any JSON value, null included, kept byte for byte.
		desc.body, desc.hasBody = raw, true
	}
	return err
}

// jsonString returns raw's value if raw is a JSON string. Any other value, null included, returns
// false.
func jsonString(raw json.RawMessage) (string, bool) {
	tok, err := json.NewDecoder(bytes.NewReader(raw)).Token()
	if err != nil {
		return "", false
	}
	s, ok := tok.(string)
	return s, ok
}

// readURLMember requires an absolute http or https URL with a host and, if ':' introduces a port, a
// port from 1 to 65535; an empty port is invalid. The URL is returned unchanged.
func readURLMember(raw json.RawMessage) (string, error) {
	s, ok := jsonString(raw)
	if !ok {
		return "", payloadError("url", "not a string")
	}
	u, err := url.Parse(s)
	if err != nil || !u.IsAbs() || (u.Scheme != "http" && u.Scheme != "https") {
		return "", payloadError("url", "not an absolute http or https URL")
	}
	if u.Hostname() == "" {
		return "", payloadError("url", "missing host")
	}
	// Since Go 1.26 url.Parse rejects an unbracketed authority with extra colons (http://h:80:80/x,
	// http://::1/x), so those fail above like a non-numeric port. With GODEBUG=urlstrictcolons=0 it
	// accepts them and splits at the last colon, leaving a colon in the host name: reject that here.
	if !strings.HasPrefix(u.Host, "[") && strings.ContainsAny(u.Hostname(), ":]") {
		return "", payloadError("url", "invalid port")
	}
	if port, hasPort := hostPort(u.Host); hasPort && !validPort(port) {
		return "", payloadError("url", "invalid port")
	}
	return s, nil
}

// hostPort returns the text after host's port separator, a ':' after any bracketed IPv6 literal,
// and whether there is one. Unlike url.URL.Port, it tells an empty port from no port.
func hostPort(host string) (string, bool) {
	i := strings.LastIndexByte(host, ':')
	if i < 0 || i < strings.LastIndexByte(host, ']') {
		return "", false
	}
	return host[i+1:], true
}

// validPort reports whether port is digits only (no sign or spaces) and from 1 to 65535.
func validPort(port string) bool {
	if port == "" || strings.Trim(port, "0123456789") != "" {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= maxPort
}

// readMethodMember requires a JSON string that is exactly GET, POST, PUT, PATCH or DELETE.
func readMethodMember(raw json.RawMessage) (string, error) {
	s, ok := jsonString(raw)
	if !ok {
		return "", payloadError("method", "not a string")
	}
	switch s {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return s, nil
	default:
		return "", payloadError("method", "unsupported method")
	}
}

// reservedHeaderNames are the headers a payload may not set, because net/http derives them from the
// request. Keys are lower case for case-insensitive lookup.
var reservedHeaderNames = map[string]bool{
	"host": true, "content-length": true, "transfer-encoding": true, "connection": true,
}

// readHeadersMember requires an object of string values and returns its pairs in payload order.
// Names must be RFC 9110 tokens, not reserved, and unique ignoring case; values must be legal field
// values. Checking here means net/http never trims, merges or rejects what the payload wrote.
// Errors never quote a name or value.
func readHeadersMember(raw json.RawMessage) ([]webhookHeader, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, payloadError("headers", "not an object")
	}
	var headers []webhookHeader
	seen := make(map[string]bool)
	for dec.More() {
		nameTok, err := dec.Token()
		if err != nil {
			return nil, payloadError("payload", "malformed JSON")
		}
		name, ok := nameTok.(string)
		if !ok { // unreachable: object keys are always string tokens
			return nil, payloadError("payload", "malformed JSON")
		}
		lower := strings.ToLower(name)
		switch {
		case !isHeaderToken(name):
			return nil, payloadError("headers", "illegal header name")
		case seen[lower]:
			return nil, payloadError("headers", "duplicate header name")
		case reservedHeaderNames[lower]:
			return nil, payloadError("headers", "reserved header name")
		}
		seen[lower] = true
		valueTok, err := dec.Token()
		value, isString := valueTok.(string)
		switch {
		case err != nil || !isString:
			return nil, payloadError("headers", "value not a string")
		case !isHeaderValue(value):
			return nil, payloadError("headers", "illegal header value")
		}
		headers = append(headers, webhookHeader{name: name, value: value})
	}
	return headers, nil
}

// isHeaderToken reports whether name is a non-empty RFC 9110 token: ASCII letters, digits and
// !#$%&'*+-.^_`|~ only.
func isHeaderToken(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isAlnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !isAlnum && !strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			return false
		}
	}
	return true
}

// isHeaderValue reports whether value is a legal field value: only HTAB, SP, 0x21-0x7E and
// 0x80-0xFF, with no SP or HTAB at either end, which net/http would trim. The empty value is legal.
func isHeaderValue(value string) bool {
	for i := range len(value) {
		c := value[i]
		if c != '\t' && c != ' ' && (c < 0x21 || c == 0x7F) {
			return false
		}
	}
	if value == "" {
		return true
	}
	first, last := value[0], value[len(value)-1]
	return first != ' ' && first != '\t' && last != ' ' && last != '\t'
}
