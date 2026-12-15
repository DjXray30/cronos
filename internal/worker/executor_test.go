package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-102: webhook payload reading. TC-103: request construction and Idempotency-Key.
// TC-104: in-place retry, waits, per-try timeout, classification, result and body handling.
// TC-105: cancellation and the Cancelled reason.
// ---------------------------------------------------------------------------

var errFakeProxy = errors.New("fake: proxy refused")

// payloadReasons is every contract §2 reason. A reason from this set holds no payload text.
var payloadReasons = []string{
	"payload: not a JSON object", "payload: malformed JSON", "payload: unknown member",
	"payload: duplicate member", "payload: trailing data", "url: missing", "url: not a string",
	"url: not an absolute http or https URL", "url: missing host", "url: invalid port",
	"method: not a string", "method: unsupported method", "headers: not an object",
	"headers: illegal header name", "headers: value not a string", "headers: illegal header value",
	"headers: duplicate header name", "headers: reserved header name",
}

// assertOutcome checks a result's outcome, tries and status code.
func assertOutcome(t *testing.T, got executionResult, outcome executionOutcome, tries, statusCode int) {
	t.Helper()
	if got.outcome != outcome || got.tries != tries || got.statusCode != statusCode {
		t.Errorf("result = {%s, tries %d, status %d}, want {%s, tries %d, status %d} (reason %v)",
			got.outcome, got.tries, got.statusCode, outcome, tries, statusCode, got.reason)
	}
}

// assertNoAnswer checks that a result carries no status and no body.
func assertNoAnswer(t *testing.T, got executionResult) {
	t.Helper()
	if got.statusCode != 0 || got.body != nil || got.truncated {
		t.Errorf("result status %d, body %q, truncated %v; want no answer", got.statusCode, got.body, got.truncated)
	}
}

// assertReasonIs requires errors.Is(reason, target) for every target.
func assertReasonIs(t *testing.T, reason error, targets ...error) {
	t.Helper()
	for _, target := range targets {
		if !errors.Is(reason, target) {
			t.Errorf("errors.Is(%v, %v) = false, want true", reason, target)
		}
	}
}

// assertReasonIsNot requires !errors.Is(reason, target) for every target.
func assertReasonIsNot(t *testing.T, reason error, targets ...error) {
	t.Helper()
	for _, target := range targets {
		if errors.Is(reason, target) {
			t.Errorf("errors.Is(%v, %v) = true, want false", reason, target)
		}
	}
}

// assertRequestCount requires exactly n requests.
func assertRequestCount(t *testing.T, transport *scriptedTransport, n int) {
	t.Helper()
	if got := len(transport.requests()); got != n {
		t.Errorf("transport received %d requests, want %d", got, n)
	}
}

// assertBodiesClosed requires every opened body to be closed, and want of them.
func assertBodiesClosed(t *testing.T, transport *scriptedTransport, want int) {
	t.Helper()
	if opened, closed := transport.bodies(); opened != want || closed != want {
		t.Errorf("bodies opened %d, closed %d; want %d and %d", opened, closed, want, want)
	}
}

// unexpectedTry fails the test if a request is sent.
func unexpectedTry(t *testing.T) func(int, *http.Request) scriptedAnswer {
	t.Helper()
	return func(try int, _ *http.Request) scriptedAnswer {
		t.Errorf("try %d sent, want none", try)
		return reply(http.StatusOK, "")
	}
}

// executeOnce runs one execution of payload with the test sender and returns its result and
// transport.
func executeOnce(t *testing.T, payload string, respond func(int, *http.Request) scriptedAnswer) (executionResult, *scriptedTransport) {
	t.Helper()
	transport := newScriptedTransport(respond)
	sender, _, _ := newTestWebhookSender(t, transport)
	return sender.execute(t.Context(), taskWithPayload(payload), identityRedact), transport
}

// executeOne runs payload against a 200 and returns the single request sent.
func executeOne(t *testing.T, task claimedTask) recordedRequest {
	t.Helper()
	transport := newScriptedTransport(alwaysReply(reply(http.StatusOK, "ok")))
	sender, _, _ := newTestWebhookSender(t, transport)
	got := sender.execute(t.Context(), task, identityRedact)
	assertOutcome(t, got, executionSucceeded, 1, http.StatusOK)
	reqs := transport.requests()
	if len(reqs) != 1 {
		t.Fatalf("transport received %d requests, want 1", len(reqs))
	}
	return reqs[0]
}

// ---------------------------------------------------------------------------
// TC-102
// ---------------------------------------------------------------------------

func TestParseWebhookDescription_Valid(t *testing.T) {
	cases := []struct {
		name      string
		payload   string
		wantEmpty bool
		want      webhookDescription
	}{
		{name: "empty object", payload: `{}`, wantEmpty: true},
		{name: "empty object with space", payload: "{ \n\t}", wantEmpty: true},
		{name: "url only", payload: `{"url":"http://h.test/x"}`, want: webhookDescription{url: "http://h.test/x", method: http.MethodPost}},
		{
			name:    "all four members",
			payload: `{"url":"https://r.example:8443/hooks?a=1","method":"PATCH","headers":{"X-B":"2","x-a":"1"},"body":{"a":[1,2]}}`,
			want: webhookDescription{
				url: "https://r.example:8443/hooks?a=1", method: http.MethodPatch,
				headers: []webhookHeader{{"X-B", "2"}, {"x-a", "1"}},
				body:    []byte(`{"a":[1,2]}`), hasBody: true,
			},
		},
		{
			name:    "null body",
			payload: `{"url":"http://h.test/","body":null}`,
			want:    webhookDescription{url: "http://h.test/", method: http.MethodPost, body: []byte(`null`), hasBody: true},
		},
		{
			name:    "string body keeps quotes and escapes",
			payload: `{"url":"http://h.test/","body":"<a href=\"x\">é\n</a>"}`,
			want:    webhookDescription{url: "http://h.test/", method: http.MethodPost, body: []byte(`"<a href=\"x\">é\n</a>"`), hasBody: true},
		},
		{
			name:    "stored jsonb spacing kept",
			payload: `{"url": "http://h.test/", "body": {"a": 1, "b": [true, null]}}`,
			want:    webhookDescription{url: "http://h.test/", method: http.MethodPost, body: []byte(`{"a": 1, "b": [true, null]}`), hasBody: true},
		},
		{
			name:    "method GET",
			payload: `{"method":"GET","url":"http://[::1]:8080/x"}`,
			want:    webhookDescription{url: "http://[::1]:8080/x", method: http.MethodGet},
		},
		{
			name:    "method POST",
			payload: `{"method":"POST","url":"http://[::1]:8080/x"}`,
			want:    webhookDescription{url: "http://[::1]:8080/x", method: http.MethodPost},
		},
		{
			name:    "method PUT",
			payload: `{"method":"PUT","url":"http://[::1]:8080/x"}`,
			want:    webhookDescription{url: "http://[::1]:8080/x", method: http.MethodPut},
		},
		{
			name:    "method PATCH",
			payload: `{"method":"PATCH","url":"http://[::1]:8080/x"}`,
			want:    webhookDescription{url: "http://[::1]:8080/x", method: http.MethodPatch},
		},
		{
			name:    "method DELETE",
			payload: `{"method":"DELETE","url":"http://[::1]:8080/x"}`,
			want:    webhookDescription{url: "http://[::1]:8080/x", method: http.MethodDelete},
		},
		{
			name:    "empty and non-ASCII header values",
			payload: `{"url":"http://h.test/","headers":{"Authorization":"","X-Name":"Zoë\tB"}}`,
			want: webhookDescription{
				url: "http://h.test/", method: http.MethodPost,
				headers: []webhookHeader{{"Authorization", ""}, {"X-Name", "Zoë\tB"}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desc, empty, err := parseWebhookDescription([]byte(tc.payload))
			if err != nil || empty != tc.wantEmpty {
				t.Fatalf("parseWebhookDescription() = (_, %v, %v), want (_, %v, nil)", empty, err, tc.wantEmpty)
			}
			if !reflect.DeepEqual(desc, tc.want) {
				t.Errorf("description = %+v (body %s), want %+v (body %s)", desc, desc.body, tc.want, tc.want.body)
			}
		})
	}
}

func TestParseWebhookDescription_InvalidClasses(t *testing.T) {
	cases := []struct{ name, payload, reason string }{
		{"null", `null`, "payload: not a JSON object"},
		{"array", `[]`, "payload: not a JSON object"},
		{"string", `"x"`, "payload: not a JSON object"},
		{"number", `1`, "payload: not a JSON object"},
		{"empty input", ``, "payload: not a JSON object"},
		{"cut after member name", `{"url":`, "payload: malformed JSON"},
		{"missing colon", `{"url" "http://h.test/"}`, "payload: malformed JSON"},
		{"trailing comma", `{"url":"http://h.test/",}`, "payload: malformed JSON"},
		{"unclosed object", `{"url":"http://h.test/"`, "payload: malformed JSON"},
		{"not JSON", `s3cr3tWord`, "payload: malformed JSON"},
		{"case-variant member", `{"URL":"http://h.test/"}`, "payload: unknown member"},
		{"unknown member", `{"url":"http://h.test/","s3cr3tMember":"s3cr3tValue"}`, "payload: unknown member"},
		{"duplicate url", `{"url":"http://h.test/","url":"http://h.test/"}`, "payload: duplicate member"},
		{"trailing object", `{"url":"http://h.test/"} {}`, "payload: trailing data"},
		{"trailing garbage", `{"url":"http://h.test/"}s3cr3t`, "payload: trailing data"},
		{"url missing", `{"method":"GET"}`, "url: missing"},
		{"url null", `{"url":null}`, "url: not a string"},
		{"url number", `{"url":5}`, "url: not a string"},
		{"url relative", `{"url":"/s3cr3t/x"}`, "url: not an absolute http or https URL"},
		{"url ftp", `{"url":"ftp://s3cr3t.test/x"}`, "url: not an absolute http or https URL"},
		{"url unparseable", `{"url":"http://s3cr3t.test/%zz"}`, "url: not an absolute http or https URL"},
		{"url non-numeric port", `{"url":"http://s3cr3t.test:abc/x"}`, "url: not an absolute http or https URL"},
		{"url opaque", `{"url":"http:s3cr3t"}`, "url: missing host"},
		{"url empty authority", `{"url":"http:///x"}`, "url: missing host"},
		{"url port only", `{"url":"http://:80/x"}`, "url: missing host"},
		{"url user-info only", `{"url":"http://s3cr3t@/x"}`, "url: missing host"},
		{"url port 0", `{"url":"http://s3cr3t.test:0/x"}`, "url: invalid port"},
		{"url port 65536", `{"url":"http://s3cr3t.test:65536/x"}`, "url: invalid port"},
		{"url empty port", `{"url":"http://s3cr3t.test:/x"}`, "url: invalid port"},
		{"url repeated port", `{"url":"http://s3cr3t.test:80:80/x"}`, "url: not an absolute http or https URL"},
		{"url unbracketed IPv6", `{"url":"http://::1/x"}`, "url: not an absolute http or https URL"},
		{"url two colons", `{"url":"http://s3cr3t:b:80/x"}`, "url: not an absolute http or https URL"},
		{"method null", `{"url":"http://h.test/","method":null}`, "method: not a string"},
		{"method lower case", `{"url":"http://h.test/","method":"post"}`, "method: unsupported method"},
		{"method HEAD", `{"url":"http://h.test/","method":"HEAD"}`, "method: unsupported method"},
		{"headers null", `{"url":"http://h.test/","headers":null}`, "headers: not an object"},
		{"headers array", `{"url":"http://h.test/","headers":[]}`, "headers: not an object"},
		{"header name with space", `{"url":"http://h.test/","headers":{"s3cr3t name":"v"}}`, "headers: illegal header name"},
		{"header name empty", `{"url":"http://h.test/","headers":{"":"v"}}`, "headers: illegal header name"},
		{"header value number", `{"url":"http://h.test/","headers":{"X-S3cr3t":1}}`, "headers: value not a string"},
		{"header value object", `{"url":"http://h.test/","headers":{"X-S3cr3t":{"a":"s3cr3t"}}}`, "headers: value not a string"},
		{"header value control byte", `{"url":"http://h.test/","headers":{"X-A":"s3cr3t\u0001x"}}`, "headers: illegal header value"},
		{"header value DEL", `{"url":"http://h.test/","headers":{"X-A":"s3cr3t\u007f"}}`, "headers: illegal header value"},
		{"header value leading space", `{"url":"http://h.test/","headers":{"X-A":" s3cr3t"}}`, "headers: illegal header value"},
		{"header value trailing tab", `{"url":"http://h.test/","headers":{"X-A":"s3cr3t\t"}}`, "headers: illegal header value"},
		{"header names differ in case", `{"url":"http://h.test/","headers":{"X-Trace":"a","x-trace":"b"}}`, "headers: duplicate header name"},
		{"reserved host", `{"url":"http://h.test/","headers":{"host":"s3cr3t"}}`, "headers: reserved header name"},
		{"reserved Content-Length", `{"url":"http://h.test/","headers":{"Content-Length":"1"}}`, "headers: reserved header name"},
		{"reserved TRANSFER-ENCODING", `{"url":"http://h.test/","headers":{"TRANSFER-ENCODING":"chunked"}}`, "headers: reserved header name"},
		{"reserved connection", `{"url":"http://h.test/","headers":{"connection":"close"}}`, "headers: reserved header name"},
		{"first violation in document order", `{"method":"HEAD","url":"ftp://s3cr3t.test/"}`, "method: unsupported method"},
		{"member check before url missing", `{"headers":{"X-A":1}}`, "headers: value not a string"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desc, empty, err := parseWebhookDescription([]byte(tc.payload))
			if err == nil || empty || !reflect.DeepEqual(desc, webhookDescription{}) {
				t.Fatalf("parseWebhookDescription() = (%+v, %v, %v), want (zero, false, error)", desc, empty, err)
			}
			if want := "invalid webhook payload: " + tc.reason; err.Error() != want {
				t.Errorf("err = %q, want %q", err, want)
			}
			if !errors.Is(err, errInvalidWebhookPayload) {
				t.Errorf("errors.Is(%v, errInvalidWebhookPayload) = false", err)
			}
			if !slices.Contains(payloadReasons, strings.TrimPrefix(err.Error(), "invalid webhook payload: ")) {
				t.Errorf("err %q is not a contract reason", err)
			}
			for _, leak := range []string{"s3cr3t", "S3cr3t", "h.test", "X-A", "X-Trace", "chunked"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("err %q contains payload text %q", err, leak)
				}
			}
		})
	}
}

func TestExecuteWebhook_InvalidPayloadSendsNothing(t *testing.T) {
	payloads := []string{
		`[]`, `{"url":"http://h.test/","x":1}`, `{"url":"ftp://h.test/"}`, `{"url":"http://h.test:0/"}`,
		`{"url":"http://h.test/","method":"TRACE"}`, `{"url":"http://h.test/","headers":{"Host":"h"}}`,
		`{"method":"GET"}`,
	}
	for _, payload := range payloads {
		t.Run(payload, func(t *testing.T) {
			transport := newScriptedTransport(unexpectedTry(t))
			sender, timers, bounds := newTestWebhookSender(t, transport)
			_, _, parseErr := parseWebhookDescription([]byte(payload))
			got := sender.execute(t.Context(), taskWithPayload(payload), identityRedact)
			assertOutcome(t, got, executionPermanentFailure, 0, 0)
			assertNoAnswer(t, got)
			if got.reason == nil || parseErr == nil || got.reason.Error() != parseErr.Error() {
				t.Errorf("reason = %v, want the parse error %v", got.reason, parseErr)
			}
			assertRequestCount(t, transport, 0)
			if n, b := len(timers.durations()), bounds.count(); n != 0 || b != 0 {
				t.Errorf("timers %d, bounds %d; want none", n, b)
			}
		})
	}
}

func TestExecuteWebhook_EmptyObjectIsNoOpSuccess(t *testing.T) {
	for _, payload := range []string{`{}`, `{ }`} {
		t.Run(payload, func(t *testing.T) {
			got, transport := executeOnce(t, payload, unexpectedTry(t))
			if got.outcome != executionSucceeded || got.tries != 0 || got.body != nil || got.truncated || got.reason != nil {
				t.Errorf("result = %+v, want Success with 0 tries, no status, no body, no reason", got)
			}
			assertNoAnswer(t, got)
			assertRequestCount(t, transport, 0)
		})
	}
	t.Run("null", func(t *testing.T) {
		got, transport := executeOnce(t, `null`, unexpectedTry(t))
		assertOutcome(t, got, executionPermanentFailure, 0, 0)
		if got.reason == nil || got.reason.Error() != "invalid webhook payload: "+"payload: not a JSON object" {
			t.Errorf("reason = %v, want the not-an-object reason", got.reason)
		}
		assertRequestCount(t, transport, 0)
	})
}

// ---------------------------------------------------------------------------
// TC-103
// ---------------------------------------------------------------------------

// assertHeaderValues requires header to hold exactly want under name.
func assertHeaderValues(t *testing.T, header http.Header, name string, want ...string) {
	t.Helper()
	if got := header.Values(name); !slices.Equal(got, want) {
		t.Errorf("header %s = %q, want %q", name, got, want)
	}
}

func TestExecuteWebhook_RequestFromPayload(t *testing.T) {
	t.Run("PUT with headers and JSON body", func(t *testing.T) {
		const body = `{"order":7,"lines":["a","b"]}`
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/hook?x=1","method":"PUT",`+
			`"headers":{"x-trace":"abc","X-Tenant":"t 1"},"body":`+body+`}`))
		if req.method != http.MethodPut || req.url != "http://receiver.test/hook?x=1" {
			t.Errorf("request %s %s, want PUT http://receiver.test/hook?x=1", req.method, req.url)
		}
		if string(req.body) != body {
			t.Errorf("body %q, want %q", req.body, body)
		}
		if req.contentLength != int64(len(body)) {
			t.Errorf("ContentLength %d, want the body length %d", req.contentLength, len(body))
		}
		want := http.Header{
			"X-Trace": {"abc"}, "X-Tenant": {"t 1"}, "Content-Type": {"application/json"},
			"Idempotency-Key": {"task-1_1"},
		}
		if !reflect.DeepEqual(req.header, want) {
			t.Errorf("headers %v, want %v", req.header, want)
		}
	})
	t.Run("url only", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/hook"}`))
		if req.method != http.MethodPost || len(req.body) != 0 || req.contentLength != 0 {
			t.Errorf("request %s with body %q (ContentLength %d), want POST with no body", req.method, req.body, req.contentLength)
		}
		if !reflect.DeepEqual(req.header, http.Header{"Idempotency-Key": {"task-1_1"}}) {
			t.Errorf("headers %v, want only Idempotency-Key", req.header)
		}
	})
	t.Run("no body but payload Content-Type", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/hook","headers":{"Content-Type":"text/csv"}}`))
		assertHeaderValues(t, req.header, "Content-Type", "text/csv")
		if len(req.body) != 0 {
			t.Errorf("body %q, want none", req.body)
		}
	})
	t.Run("body with payload content-type", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/hook","headers":{"content-type":"text/plain"},"body":"hi"}`))
		assertHeaderValues(t, req.header, "Content-Type", "text/plain")
		if string(req.body) != `"hi"` {
			t.Errorf("body %q, want %q", req.body, `"hi"`)
		}
	})
	t.Run("basic auth from user-info", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://u:p@receiver.test/x"}`))
		assertHeaderValues(t, req.header, "Authorization", "Basic dTpw")
	})
	t.Run("payload authorization kept", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://u:p@receiver.test/x","headers":{"authorization":"Bearer t"}}`))
		assertHeaderValues(t, req.header, "Authorization", "Bearer t")
	})
	t.Run("empty payload authorization kept", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://u:p@receiver.test/x","headers":{"Authorization":""}}`))
		assertHeaderValues(t, req.header, "Authorization", "")
	})
	t.Run("no Accept-Encoding", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/x","body":{}}`))
		if v := req.header.Values("Accept-Encoding"); len(v) != 0 {
			t.Errorf("Accept-Encoding %q, want none", v)
		}
	})
}

func TestExecuteWebhook_StringBodySentAsJSONText(t *testing.T) {
	const stored = `"<order id='7'/>"`
	t.Run("no Content-Type", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/x","body":`+stored+`}`))
		if string(req.body) != stored {
			t.Errorf("body %q, want the JSON text %q", req.body, stored)
		}
		assertHeaderValues(t, req.header, "Content-Type", "application/json")
	})
	t.Run("payload Content-Type", func(t *testing.T) {
		req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/x","headers":{"Content-Type":"application/xml"},"body":`+stored+`}`))
		if string(req.body) != stored {
			t.Errorf("body %q, want the JSON text %q", req.body, stored)
		}
		assertHeaderValues(t, req.header, "Content-Type", "application/xml")
	})
}

func TestExecuteWebhook_IdempotencyKey(t *testing.T) {
	t.Run("task id and attempt count", func(t *testing.T) {
		task := taskWithPayload(`{"url":"http://receiver.test/x"}`)
		task.attemptCount = 3
		assertHeaderValues(t, executeOne(t, task).header, "Idempotency-Key", "task-1_3")
	})
	for _, name := range []string{"Idempotency-Key", "idempotency-key", "IDEMPOTENCY-KEY"} {
		t.Run("payload "+name+" replaced", func(t *testing.T) {
			req := executeOne(t, taskWithPayload(`{"url":"http://receiver.test/x","headers":{"`+name+`":"client-key"}}`))
			assertHeaderValues(t, req.header, "Idempotency-Key", "task-1_1")
		})
	}
}

// ---------------------------------------------------------------------------
// TC-104
// ---------------------------------------------------------------------------

func TestExecuteWebhook_StatusClassification(t *testing.T) {
	cases := []struct {
		name    string
		answer  scriptedAnswer
		outcome executionOutcome
	}{
		{"200", reply(http.StatusOK, "ok"), executionSucceeded},
		{"201", reply(http.StatusCreated, `{"id":1}`), executionSucceeded},
		{"204", reply(http.StatusNoContent, ""), executionSucceeded},
		{"301", reply(http.StatusMovedPermanently, "moved"), executionPermanentFailure},
		{"302 with unparseable Location", scriptedAnswer{
			status: http.StatusFound, body: []byte("found"), header: http.Header{"Location": {"http://[::1"}},
		}, executionPermanentFailure},
		{"307 with no Location", reply(http.StatusTemporaryRedirect, ""), executionPermanentFailure},
		{"400", reply(http.StatusBadRequest, "bad"), executionPermanentFailure},
		{"404", reply(http.StatusNotFound, "missing"), executionPermanentFailure},
		{"408", reply(http.StatusRequestTimeout, ""), executionPermanentFailure},
		{"429", reply(http.StatusTooManyRequests, "slow down"), executionPermanentFailure},
		{"100", reply(http.StatusContinue, ""), executionPermanentFailure},
		{"199", reply(199, "odd"), executionPermanentFailure},
		{"600", reply(600, "odd"), executionPermanentFailure},
		{"999", reply(999, "odd"), executionPermanentFailure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, transport := executeOnce(t, `{"url":"http://receiver.test/x"}`, alwaysReply(tc.answer))
			assertOutcome(t, got, tc.outcome, 1, tc.answer.status)
			if !bytes.Equal(got.body, tc.answer.body) || got.truncated {
				t.Errorf("body %q (truncated %v), want %q", got.body, got.truncated, tc.answer.body)
			}
			if tc.outcome == executionSucceeded {
				if got.reason != nil {
					t.Errorf("reason = %v, want nil", got.reason)
				}
			} else {
				want := fmt.Sprintf("worker: execution: webhook answered: HTTP %d", tc.answer.status)
				if got.reason == nil || got.reason.Error() != want {
					t.Errorf("reason = %v, want %q", got.reason, want)
				}
				assertReasonIs(t, got.reason, errWebhookStatus)
			}
			assertRequestCount(t, transport, 1)
			assertBodiesClosed(t, transport, 1)
		})
	}
}

func TestExecuteWebhook_ResponseBodyCap(t *testing.T) {
	cases := []struct {
		name          string
		status, size  int
		outcome       executionOutcome
		wantTruncated bool
	}{
		{"exactly the cap", http.StatusOK, maxResponseBodyBytes, executionSucceeded, false},
		{"one byte over", http.StatusOK, maxResponseBodyBytes + 1, executionSucceeded, true},
		{"far over", http.StatusOK, 1_000_000, executionSucceeded, true},
		{"404 far over", http.StatusNotFound, 1_000_000, executionPermanentFailure, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := bytes.Repeat([]byte("x"), tc.size)
			got, transport := executeOnce(t, `{"url":"http://receiver.test/x"}`,
				alwaysReply(scriptedAnswer{status: tc.status, body: body}))
			assertOutcome(t, got, tc.outcome, 1, tc.status)
			if !bytes.Equal(got.body, body[:min(tc.size, maxResponseBodyBytes)]) || got.truncated != tc.wantTruncated {
				t.Errorf("body %d bytes (truncated %v), want %d bytes (truncated %v)",
					len(got.body), got.truncated, min(tc.size, maxResponseBodyBytes), tc.wantTruncated)
			}
			assertBodiesClosed(t, transport, 1)
		})
	}
}

func TestNewWebhookSender_ProductionSettings(t *testing.T) {
	s := newWebhookSender()
	if s.transport == nil || s.newRetryTimer == nil || s.randInt64N == nil || s.withTryTimeout == nil {
		t.Fatalf("sender %+v has a nil seam", s)
	}
	tr, ok := s.transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T, want *http.Transport", s.transport)
	}
	if !tr.DisableKeepAlives || !tr.DisableCompression || tr.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("transport keep-alives off %v, compression off %v, TLS handshake %s; want both off and 10s",
			tr.DisableKeepAlives, tr.DisableCompression, tr.TLSHandshakeTimeout)
	}
	if tr.Proxy == nil || tr.DialContext == nil {
		t.Error("transport has no Proxy or DialContext")
	}
	if maxWebhookTries != 4 || firstWebhookRetryDelay != time.Second || webhookTryTimeout != 30*time.Second || maxResponseBodyBytes != 262_144 {
		t.Errorf("constants %d, %s, %s, %d; want 4, 1s, 30s, 262144",
			maxWebhookTries, firstWebhookRetryDelay, webhookTryTimeout, maxResponseBodyBytes)
	}
}

func TestExecuteWebhook_RetriesIdenticalTries(t *testing.T) {
	transport := newScriptedTransport(replySequence(
		reply(http.StatusServiceUnavailable, "busy"), reply(http.StatusServiceUnavailable, "busy"),
		reply(http.StatusOK, `{"done":true}`)))
	sender, timers, bounds := newTestWebhookSender(t, transport)
	const payload = `{"url":"http://receiver.test/hook","method":"PATCH","headers":{"X-Trace":"t","X-Tenant":"n"},"body":{"a":1}}`
	got := sender.execute(t.Context(), taskWithPayload(payload), identityRedact)

	assertOutcome(t, got, executionSucceeded, 3, http.StatusOK)
	if string(got.body) != `{"done":true}` || got.reason != nil {
		t.Errorf("body %q, reason %v; want the third body and no reason", got.body, got.reason)
	}
	reqs := transport.requests()
	if len(reqs) != 3 {
		t.Fatalf("transport received %d requests, want 3", len(reqs))
	}
	for i, r := range reqs[1:] {
		if r.method != reqs[0].method || r.url != reqs[0].url || !reflect.DeepEqual(r.header, reqs[0].header) || !bytes.Equal(r.body, reqs[0].body) {
			t.Errorf("try %d = %s %s %v %q, want identical to try 1 %s %s %v %q",
				i+2, r.method, r.url, r.header, r.body, reqs[0].method, reqs[0].url, reqs[0].header, reqs[0].body)
		}
	}
	assertHeaderValues(t, reqs[2].header, "Idempotency-Key", "task-1_1")
	if n := len(timers.durations()); n != 2 {
		t.Errorf("%d waits, want 2", n)
	}
	assertBodiesClosed(t, transport, 3)
	if !bounds.allReleased() || bounds.count() != 3 {
		t.Errorf("try bounds %d, all released %v; want 3, true", bounds.count(), bounds.allReleased())
	}
}

func TestExecuteWebhook_RetryWaitJitterBounds(t *testing.T) {
	cases := []struct {
		name string
		low  bool
		want []time.Duration
	}{
		{"low end", true, []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}},
		{"high end", false, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := newScriptedTransport(alwaysReply(reply(http.StatusInternalServerError, "")))
			sender, timers, _ := newTestWebhookSender(t, transport)
			jitter := newPinnedJitter(tc.low)
			sender.randInt64N = jitter.int64N
			got := sender.execute(t.Context(), taskWithPayload(`{"url":"http://receiver.test/x"}`), identityRedact)
			assertOutcome(t, got, executionTransientFailure, 4, http.StatusInternalServerError)
			if d := timers.durations(); !slices.Equal(d, tc.want) {
				t.Errorf("waits %v, want %v", d, tc.want)
			}
			if k := jitter.calls(); !slices.Equal(k, []int64{500_000_001, 1_000_000_001, 2_000_000_001}) {
				t.Errorf("jitter called with %v, want [500000001 1000000001 2000000001]", k)
			}
			if !timers.allStopped() {
				t.Error("a wait timer was not stopped")
			}
		})
	}
}

func TestExecuteWebhook_PersistentFailureUsesFourTries(t *testing.T) {
	t.Run("5xx on every try", func(t *testing.T) {
		got, transport := executeOnce(t, `{"url":"http://receiver.test/x"}`, alwaysReply(reply(http.StatusInternalServerError, "down")))
		assertOutcome(t, got, executionTransientFailure, 4, http.StatusInternalServerError)
		if string(got.body) != "down" {
			t.Errorf("body %q, want the last answer's", got.body)
		}
		if got.reason == nil || got.reason.Error() != "worker: execution: webhook answered: HTTP 500" {
			t.Errorf("reason = %v, want the HTTP 500 reason", got.reason)
		}
		assertReasonIs(t, got.reason, errWebhookStatus)
		assertRequestCount(t, transport, 4)
	})
	t.Run("network failure on every try", func(t *testing.T) {
		got, transport := executeOnce(t, `{"url":"http://receiver.test/x"}`, alwaysReply(networkFailure()))
		assertOutcome(t, got, executionTransientFailure, 4, 0)
		assertNoAnswer(t, got)
		assertReasonIs(t, got.reason, errWebhookNetwork)
		if !strings.HasPrefix(got.reason.Error(), "worker: execution: network failure: dial tcp: connect: connection refused") {
			t.Errorf("reason = %q, want the network-failure text", got.reason)
		}
		assertRequestCount(t, transport, 4)
	})
	t.Run("503 then network failure", func(t *testing.T) {
		got, transport := executeOnce(t, `{"url":"http://receiver.test/x"}`, replySequence(
			reply(http.StatusServiceUnavailable, "busy"), reply(http.StatusServiceUnavailable, "busy"),
			reply(http.StatusServiceUnavailable, "busy"), networkFailure()))
		assertOutcome(t, got, executionTransientFailure, 4, 0)
		assertNoAnswer(t, got)
		assertReasonIs(t, got.reason, errWebhookNetwork)
		assertRequestCount(t, transport, 4)
	})
}

func TestExecuteWebhook_PerTryTimeoutIsNetworkFailure(t *testing.T) {
	t.Run("one try expires", func(t *testing.T) {
		transport := newScriptedTransport(replySequence(scriptedAnswer{block: true}, reply(http.StatusOK, "ok")))
		sender, _, bounds := newTestWebhookSender(t, transport)
		result := startExecute(t.Context(), sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), identityRedact)
		bounds.waitCreated(t, 1)
		if d := bounds.duration(0); d != 30*time.Second {
			t.Errorf("try bound %s, want 30s", d)
		}
		transport.waitForRequests(t, 1)
		bounds.expire(0)
		got := awaitExecution(t, result)
		assertOutcome(t, got, executionSucceeded, 2, http.StatusOK)
		if !bounds.allReleased() {
			t.Error("a try bound was not released")
		}
	})
	t.Run("every try expires", func(t *testing.T) {
		transport := newScriptedTransport(alwaysReply(scriptedAnswer{block: true}))
		sender, _, bounds := newTestWebhookSender(t, transport)
		result := startExecute(t.Context(), sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), identityRedact)
		for i := range maxWebhookTries {
			transport.waitForRequests(t, i+1)
			bounds.expire(i)
		}
		got := awaitExecution(t, result)
		assertOutcome(t, got, executionTransientFailure, 4, 0)
		assertNoAnswer(t, got)
		assertReasonIs(t, got.reason, errWebhookNetwork, context.DeadlineExceeded)
		if !bounds.allReleased() || bounds.count() != 4 {
			t.Errorf("try bounds %d, all released %v; want 4, true", bounds.count(), bounds.allReleased())
		}
	})
}

func TestExecuteWebhook_ReasonsNeverRevealSecrets(t *testing.T) {
	const (
		sentinelUser   = "s3ntUser"
		sentinelPass   = "s3ntPass"
		sentinelTok    = "s3ntTok"
		sentinelHdr    = "X-S3nt-Name"
		sentinelValue  = "s3ntHeaderValue"
		sentinelBody   = "s3ntRequestBody"
		sentinelLease  = "s3ntLease"
		sentinelAnswer = "s3ntResponseBody"
	)
	sentinelURL := "http://" + sentinelUser + ":" + sentinelPass + "@127.0.0.1:9/p?token=" + sentinelTok
	otherURL := "http://" + sentinelUser + "@proxy.invalid/?token=" + sentinelTok
	payload := `{"url":"` + sentinelURL + `","headers":{"` + sentinelHdr + `":"` + sentinelValue + `"},"body":"` + sentinelBody + `"}`
	task := taskWithPayload(payload)
	task.leaseToken = sentinelLease
	inner := networkFailure().err
	sentinels := []string{sentinelUser, sentinelPass, sentinelTok, sentinelHdr, sentinelValue, sentinelBody, sentinelLease, sentinelAnswer}

	assertClean := func(t *testing.T, reason error) {
		t.Helper()
		for _, text := range []string{reason.Error(), fmt.Sprintf("%+v", reason)} {
			for _, s := range sentinels {
				if strings.Contains(text, s) {
					t.Errorf("reason %q contains %q", text, s)
				}
			}
		}
		if errors.As(reason, new(*url.Error)) {
			t.Errorf("reason %v still holds a *url.Error", reason)
		}
	}
	shapes := []struct {
		name string
		err  error
		want string
	}{
		{"single url.Error", &url.Error{Op: "Post", URL: sentinelURL, Err: inner}, "worker: execution: network failure: " + inner.Error()},
		{"double wrap", &url.Error{Op: "Post", URL: sentinelURL, Err: fmt.Errorf("%w: %s: %w", errFakeProxy, sentinelURL, &url.Error{Op: "Get", URL: otherURL, Err: inner})}, "worker: execution: network failure: " + inner.Error()},
		{"nil Err", &url.Error{Op: "Post", URL: sentinelURL}, "worker: execution: network failure: no error detail"},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			transport := newScriptedTransport(alwaysReply(scriptedAnswer{err: shape.err}))
			sender, _, _ := newTestWebhookSender(t, transport)
			got := sender.execute(t.Context(), task, identityRedact)
			assertOutcome(t, got, executionTransientFailure, 4, 0)
			assertReasonIs(t, got.reason, errWebhookNetwork)
			if got.reason.Error() != shape.want {
				t.Errorf("reason = %q, want %q", got.reason, shape.want)
			}
			assertClean(t, got.reason)
		})
	}
	t.Run("500 with a sentinel body", func(t *testing.T) {
		transport := newScriptedTransport(alwaysReply(reply(http.StatusInternalServerError, sentinelAnswer)))
		sender, _, _ := newTestWebhookSender(t, transport)
		got := sender.execute(t.Context(), task, identityRedact)
		assertOutcome(t, got, executionTransientFailure, 4, http.StatusInternalServerError)
		assertClean(t, got.reason)
		if string(got.body) != sentinelAnswer {
			t.Errorf("body %q, want the answer's body", got.body)
		}
	})
}

// ---------------------------------------------------------------------------
// TC-105
// ---------------------------------------------------------------------------

var errFakeRenewalBroke = errors.New("renewal broke")

// heartbeatFailedCause is the S-16 cause shape for a failed renewal.
func heartbeatFailedCause() error {
	return fmt.Errorf("%w: %w", errHeartbeatFailed, errFakeRenewalBroke)
}

func TestExecuteWebhook_CancelledDuringTry(t *testing.T) {
	const payload = `{"url":"http://receiver.test/x"}`
	cases := []struct {
		name     string
		answer   scriptedAnswer
		cause    error
		wantIs   []error
		wantNot  []error
		wantBody int
	}{
		{"lease lost", scriptedAnswer{block: true}, errLeaseLost, []error{errLeaseLost}, []error{errHeartbeatFailed}, 0},
		{"heartbeat failed", scriptedAnswer{block: true}, heartbeatFailedCause(), []error{errHeartbeatFailed}, []error{errLeaseLost}, 0},
		{"after status line", scriptedAnswer{status: http.StatusOK, body: []byte("ok"), bodyBlock: true}, errLeaseLost, []error{errLeaseLost}, nil, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := newScriptedTransport(alwaysReply(tc.answer))
			sender, _, bounds := newTestWebhookSender(t, transport)
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			result := startExecute(ctx, sender, taskWithPayload(payload), identityRedact)
			transport.waitForRequests(t, 1)
			cancel(tc.cause)
			got := awaitExecution(t, result)
			assertOutcome(t, got, executionCancelled, 1, 0)
			assertNoAnswer(t, got)
			assertReasonIs(t, got.reason, append([]error{errExecutionCancelled, context.Canceled}, tc.wantIs...)...)
			assertReasonIsNot(t, got.reason, tc.wantNot...)
			assertRequestCount(t, transport, 1)
			assertBodiesClosed(t, transport, tc.wantBody)
			if !bounds.allReleased() {
				t.Error("the try bound was not released")
			}
		})
	}
}

func TestExecuteWebhook_CancelledDuringLastTry(t *testing.T) {
	busy := reply(http.StatusServiceUnavailable, "busy")
	transport := newScriptedTransport(replySequence(busy, busy, busy, scriptedAnswer{block: true}))
	sender, _, _ := newTestWebhookSender(t, transport)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	result := startExecute(ctx, sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), identityRedact)
	transport.waitForRequests(t, maxWebhookTries)
	cancel(errLeaseLost)
	got := awaitExecution(t, result)
	assertOutcome(t, got, executionCancelled, 4, 0)
	assertNoAnswer(t, got)
	assertReasonIs(t, got.reason, errExecutionCancelled, errLeaseLost)
}

// waitFixture is a sender with blocking wait timers and a cancellable context.
type waitFixture struct {
	transport *scriptedTransport
	timers    *fakeRetryTimers
	cancel    context.CancelCauseFunc
	result    <-chan executionResult
}

func startWaitFixture(t *testing.T, answers ...scriptedAnswer) *waitFixture {
	t.Helper()
	f := &waitFixture{transport: newScriptedTransport(replySequence(answers...)), timers: newFakeRetryTimers()}
	sender, _, _ := newTestWebhookSender(t, f.transport)
	sender.newRetryTimer = f.timers.factory
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() { cancel(nil) })
	f.cancel = cancel
	f.result = startExecute(ctx, sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), identityRedact)
	return f
}

func TestExecuteWebhook_CancelledDuringWait(t *testing.T) {
	t.Run("after 503", func(t *testing.T) {
		f := startWaitFixture(t, reply(http.StatusServiceUnavailable, "busy"))
		f.timers.waitCreated(t, 1)
		f.cancel(heartbeatFailedCause())
		got := awaitExecution(t, f.result)
		assertOutcome(t, got, executionCancelled, 1, http.StatusServiceUnavailable)
		if string(got.body) != "busy" {
			t.Errorf("body %q, want the 503's body", got.body)
		}
		assertReasonIs(t, got.reason, errExecutionCancelled, errHeartbeatFailed, context.Canceled)
		assertReasonIsNot(t, got.reason, errLeaseLost)
		if !f.timers.allStopped() {
			t.Error("the wait timer was not stopped")
		}
		assertRequestCount(t, f.transport, 1)
	})
	t.Run("after network failure", func(t *testing.T) {
		f := startWaitFixture(t, networkFailure())
		f.timers.waitCreated(t, 1)
		f.cancel(errLeaseLost)
		got := awaitExecution(t, f.result)
		assertOutcome(t, got, executionCancelled, 1, 0)
		assertNoAnswer(t, got)
		assertReasonIs(t, got.reason, errExecutionCancelled, errLeaseLost)
		assertRequestCount(t, f.transport, 1)
	})
	t.Run("cancelled then fired", func(t *testing.T) {
		f := startWaitFixture(t, reply(http.StatusServiceUnavailable, "busy"), reply(http.StatusOK, "ok"))
		f.timers.waitCreated(t, 1)
		f.cancel(errLeaseLost)
		f.timers.fire()
		got := awaitExecution(t, f.result)
		assertOutcome(t, got, executionCancelled, 1, http.StatusServiceUnavailable)
		assertReasonIs(t, got.reason, errLeaseLost)
		assertRequestCount(t, f.transport, 1)
		if !f.timers.allStopped() {
			t.Error("the wait timer was not stopped")
		}
	})
	t.Run("kept 5xx then network", func(t *testing.T) {
		f := startWaitFixture(t, reply(http.StatusServiceUnavailable, "busy"), networkFailure())
		f.timers.waitCreated(t, 1)
		f.timers.fire()
		f.timers.waitCreated(t, 2)
		f.cancel(errLeaseLost)
		got := awaitExecution(t, f.result)
		assertOutcome(t, got, executionCancelled, 2, 0)
		assertNoAnswer(t, got)
		assertRequestCount(t, f.transport, 2)
	})
}

func TestExecuteWebhook_ContextAlreadyEnded(t *testing.T) {
	for _, payload := range []string{`{"url":"http://receiver.test/x"}`, `{}`, `{"url":"ftp://h.test/"}`, `null`} {
		t.Run(payload, func(t *testing.T) {
			transport := newScriptedTransport(unexpectedTry(t))
			sender, timers, bounds := newTestWebhookSender(t, transport)
			retryTimers := newFakeRetryTimers()
			sender.newRetryTimer = retryTimers.factory
			ctx, cancel := context.WithCancelCause(context.Background())
			cancel(errLeaseLost)
			got := sender.execute(ctx, taskWithPayload(payload), identityRedact)
			assertOutcome(t, got, executionCancelled, 0, 0)
			assertNoAnswer(t, got)
			assertReasonIs(t, got.reason, errExecutionCancelled, errLeaseLost, context.Canceled)
			assertRequestCount(t, transport, 0)
			if n := len(timers.durations()) + int(retryTimers.created.Load()) + bounds.count(); n != 0 {
				t.Errorf("%d timers or bounds created, want 0", n)
			}
		})
	}
}

func TestExecuteWebhook_CancelledReasonRedacted(t *testing.T) {
	const (
		sentinelDSN     = "postgres://u:p%40ss%2Fw0rd@db.example:5432/cronos"
		rawPassword     = "p@ss/w0rd"
		escapedPassword = "p%40ss%2Fw0rd"
	)
	redactor := newRedactor(sentinelDSN)
	redact := func(err error) string { return redactor(err.Error()) }

	t.Run("heartbeat failed", func(t *testing.T) {
		renewErr := fmt.Errorf("%w: dial %s (password %s, escaped %s)", errFakeRenewal, sentinelDSN, rawPassword, escapedPassword)
		transport := newScriptedTransport(alwaysReply(scriptedAnswer{block: true}))
		sender, _, _ := newTestWebhookSender(t, transport)
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		result := startExecute(ctx, sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), redact)
		transport.waitForRequests(t, 1)
		cancel(fmt.Errorf("%w: %w", errHeartbeatFailed, renewErr))
		got := awaitExecution(t, result)
		assertOutcome(t, got, executionCancelled, 1, 0)
		for _, text := range []string{got.reason.Error(), fmt.Sprintf("%+v", got.reason)} {
			for _, form := range []string{sentinelDSN, rawPassword, escapedPassword} {
				if strings.Contains(text, form) {
					t.Errorf("reason %q contains %q", text, form)
				}
			}
		}
		if text := got.reason.Error(); !strings.HasPrefix(text, "worker: execution cancelled: ") || !strings.Contains(text, "[REDACTED]") {
			t.Errorf("reason %q, want the cancelled prefix and [REDACTED]", text)
		}
		assertReasonIs(t, got.reason, errHeartbeatFailed, context.Canceled)
		assertReasonIsNot(t, got.reason, renewErr, errFakeRenewal)
	})
	t.Run("drain-style ending", func(t *testing.T) {
		transport := newScriptedTransport(alwaysReply(scriptedAnswer{block: true}))
		sender, _, _ := newTestWebhookSender(t, transport)
		ctx, cancel := context.WithCancelCause(context.Background())
		result := startExecute(ctx, sender, taskWithPayload(`{"url":"http://receiver.test/x"}`), redact)
		transport.waitForRequests(t, 1)
		cancel(nil)
		got := awaitExecution(t, result)
		assertOutcome(t, got, executionCancelled, 1, 0)
		assertReasonIs(t, got.reason, errExecutionCancelled, context.Canceled)
		assertReasonIsNot(t, got.reason, errLeaseLost, errHeartbeatFailed)
		if got.reason.Error() != "worker: execution cancelled: context canceled" {
			t.Errorf("reason = %q, want the plain cancellation", got.reason)
		}
	})
}

func TestExecuteWebhook_IncompleteAnswerHasNoStatus(t *testing.T) {
	const payload = `{"url":"http://receiver.test/x"}`
	t.Run("body read fails before the cap", func(t *testing.T) {
		got, transport := executeOnce(t, payload, alwaysReply(scriptedAnswer{
			status: http.StatusOK, body: bytes.Repeat([]byte("x"), 100), bodyErrAfter: 10,
		}))
		assertOutcome(t, got, executionTransientFailure, 4, 0)
		assertNoAnswer(t, got)
		assertReasonIs(t, got.reason, errWebhookNetwork, errScriptedBodyRead)
		assertBodiesClosed(t, transport, 4)
	})
	t.Run("cancelled after the status line", func(t *testing.T) {
		transport := newScriptedTransport(alwaysReply(scriptedAnswer{status: http.StatusOK, bodyBlock: true}))
		sender, _, _ := newTestWebhookSender(t, transport)
		ctx, cancel := context.WithCancelCause(context.Background())
		result := startExecute(ctx, sender, taskWithPayload(payload), identityRedact)
		transport.waitForRequests(t, 1)
		cancel(errLeaseLost)
		got := awaitExecution(t, result)
		assertOutcome(t, got, executionCancelled, 1, 0)
		assertNoAnswer(t, got)
		assertBodiesClosed(t, transport, 1)
	})
	t.Run("read fails right after the cap", func(t *testing.T) {
		body := bytes.Repeat([]byte("y"), maxResponseBodyBytes+100)
		got, transport := executeOnce(t, payload, alwaysReply(scriptedAnswer{
			status: http.StatusOK, body: body, bodyErrAfter: maxResponseBodyBytes,
		}))
		assertOutcome(t, got, executionSucceeded, 1, http.StatusOK)
		if len(got.body) != maxResponseBodyBytes || !got.truncated {
			t.Errorf("body %d bytes (truncated %v), want %d bytes, truncated", len(got.body), got.truncated, maxResponseBodyBytes)
		}
		assertBodiesClosed(t, transport, 1)
	})
	t.Run("exactly the cap then EOF", func(t *testing.T) {
		got, _ := executeOnce(t, payload, alwaysReply(scriptedAnswer{
			status: http.StatusOK, body: bytes.Repeat([]byte("z"), maxResponseBodyBytes),
		}))
		assertOutcome(t, got, executionSucceeded, 1, http.StatusOK)
		if len(got.body) != maxResponseBodyBytes || got.truncated {
			t.Errorf("body %d bytes (truncated %v), want %d bytes, not truncated", len(got.body), got.truncated, maxResponseBodyBytes)
		}
	})
}

func TestExecuteWebhook_ClosesEveryResponseBody(t *testing.T) {
	const payload = `{"url":"http://receiver.test/x"}`
	cases := []struct {
		name    string
		answers []scriptedAnswer
		want    int
	}{
		{"retried 5xx then 200", []scriptedAnswer{reply(http.StatusBadGateway, "x"), reply(http.StatusOK, "ok")}, 2},
		{"final 404", []scriptedAnswer{reply(http.StatusNotFound, "no")}, 1},
		{"302 with unparseable Location", []scriptedAnswer{{status: http.StatusFound, header: http.Header{"Location": {"http://[::1"}}}}, 1},
		{"truncated 200", []scriptedAnswer{{status: http.StatusOK, body: bytes.Repeat([]byte("x"), 1_000_000)}}, 1},
		{"body read fails on every try", []scriptedAnswer{{status: http.StatusOK, body: []byte("0123456789abc"), bodyErrAfter: 5}}, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, transport := executeOnce(t, payload, replySequence(tc.answers...))
			assertBodiesClosed(t, transport, tc.want)
		})
	}
	t.Run("cancelled during the body read", func(t *testing.T) {
		transport := newScriptedTransport(alwaysReply(scriptedAnswer{status: http.StatusOK, bodyBlock: true}))
		sender, _, _ := newTestWebhookSender(t, transport)
		ctx, cancel := context.WithCancelCause(context.Background())
		result := startExecute(ctx, sender, taskWithPayload(payload), identityRedact)
		transport.waitForRequests(t, 1)
		cancel(errLeaseLost)
		awaitExecution(t, result)
		assertBodiesClosed(t, transport, 1)
	})
	t.Run("cancelled during a wait after a 503", func(t *testing.T) {
		f := startWaitFixture(t, reply(http.StatusServiceUnavailable, "busy"))
		f.timers.waitCreated(t, 1)
		f.cancel(errLeaseLost)
		awaitExecution(t, f.result)
		assertBodiesClosed(t, f.transport, 1)
	})
}
