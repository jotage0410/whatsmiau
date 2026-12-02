package whatsmiau

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestRedactWebhookURLForLog(t *testing.T) {
	tests := map[string]string{
		"https://api.example.test/internal/webhook?apikey=SECRET":        "https://api.example.test/internal/webhook?REDACTED",
		"https://user:SECRET@hooks.example.test/path?a=1&token=SECRET#f": "https://REDACTED@hooks.example.test/path?REDACTED",
		"https://hooks.example.test/path#SECRET":                         "https://hooks.example.test/path",
		"https://hooks.example.test/path?":                               "https://hooks.example.test/path?REDACTED",
		"http://hooks.example.test:8080/path":                            "http://hooks.example.test:8080/path",
		"http://[::1]:namedport/?apikey=SECRET":                          unparseableWebhookURL,
	}
	for input, want := range tests {
		if got := redactWebhookURLForLog(input); got != want {
			t.Errorf("redactWebhookURLForLog(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestRedactWebhookErrorForLog(t *testing.T) {
	inner := errors.New("connection refused")
	err := &url.Error{Op: "Post", URL: "https://api.example.test/internal/webhook?apikey=SECRET", Err: inner}

	redacted := redactWebhookErrorForLog(err)
	if strings.Contains(redacted.Error(), "SECRET") {
		t.Fatalf("redacted error still contains secret: %v", redacted)
	}
	if !errors.Is(redacted, inner) {
		t.Fatalf("redacted error lost its cause: %v", redacted)
	}
	if plain := errors.New("plain"); redactWebhookErrorForLog(plain) != plain {
		t.Fatal("non-url errors must pass through unchanged")
	}
	if redactWebhookErrorForLog(nil) != nil {
		t.Fatal("nil must stay nil")
	}
}

func TestDoEmitLogsDoNotLeakWebhookQuery(t *testing.T) {
	var output bytes.Buffer
	logger := zap.New(zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(&output), zap.DebugLevel,
	))
	restore := zap.ReplaceGlobals(logger)
	defer restore()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("status") == "500" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	defer server.Close()

	service := &Whatsmiau{webhookClient: &http.Client{Timeout: 2 * time.Second, CheckRedirect: rejectWebhookRedirect}}
	const secret = "SUPER_SECRET_TOKEN"
	targets := []struct {
		url     string
		headers map[string]string
	}{
		{url: closedURL + "/internal/webhook?apikey=" + secret},                                        // transport error (*url.Error)
		{url: server.URL + "/internal/webhook?status=500&apikey=" + secret},                            // 5xx
		{url: server.URL + "/internal/webhook?apikey=" + secret},                                       // 4xx
		{url: server.URL + "/internal/webhook?apikey=" + secret, headers: map[string]string{"x": "y"}}, // https refusal
		{url: "http://[::1]:namedport/?apikey=" + secret},                                              // request build error
	}
	for _, target := range targets {
		service.doEmit([]byte(`{}`), target.url, target.headers)
	}

	logs := output.String()
	if strings.Contains(logs, secret) {
		t.Fatalf("webhook logs leaked the query token:\n%s", logs)
	}
	for _, want := range []string{"failed to send webhook", "webhook returned server error", "webhook returned client error", "refusing to deliver webhook headers", "failed to create request", "/internal/webhook?REDACTED"} {
		if !strings.Contains(logs, want) {
			t.Errorf("expected logs to contain %q:\n%s", want, logs)
		}
	}
}
