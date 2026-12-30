package aliyun

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	e2b "github.com/aliyun-fc/e2b-go-sdk"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func reply(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}
func fixture(t *testing.T, fn roundTrip) *Client {
	t.Helper()
	c, err := New(Config{APIKey: "fixture-key", Region: "cn-hangzhou", Owner: "test-deploy", Transport: fn})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func commandReply(code int) *http.Response {
	var b strings.Builder
	for _, p := range []string{`{"event":{"start":{"pid":42}}}`, `{"event":{"data":{"stdout":"aGk="}}}`, `{"event":{"end":{"exitCode":` + string(rune('0'+code)) + `}}}`} {
		frame := make([]byte, 5)
		binary.BigEndian.PutUint32(frame[1:], uint32(len(p)))
		b.Write(frame)
		b.WriteString(p)
	}
	r := reply(200, b.String())
	r.Header.Set("Content-Type", "application/connect+json")
	return r
}

func TestAlibabaDataPlaneUsesInstanceHost(t *testing.T) {
	t.Setenv("E2B_SANDBOX_URL", "https://ambient.invalid")
	seen := map[string]bool{}
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" {
			t.Error("expected HTTPS")
		}
		if r.URL.Path == "/sandboxes" {
			if r.URL.Host != "api.cn-hangzhou.sandbox.aliyuncs.com" {
				t.Error("wrong control-plane host")
			}
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4","envdAccessToken":"fixture-token"}`), nil
		}
		if r.URL.Host != "49983-sb-1.cn-hangzhou.sandbox.aliyuncs.com" || (r.Host != "" && r.Host != r.URL.Host) {
			t.Errorf("wrong data-plane routing: %s", r.URL.Host)
		}
		if r.Header.Get("X-Access-Token") != "fixture-token" || r.Header.Get("X-API-Key") != "" {
			t.Error("incorrect data-plane credentials")
		}
		seen[r.URL.Path] = true
		switch r.URL.Path {
		case "/filesystem.Filesystem/MakeDir":
			return reply(200, `{}`), nil
		case "/process.Process/Start":
			return commandReply(0), nil
		case "/files":
			return reply(200, "ok"), nil
		default:
			t.Errorf("unexpected route: %s", r.URL.Path)
			return reply(500, ""), nil
		}
	})
	sb, err := c.Create(context.Background(), "s", "base", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Run(context.Background(), "echo hi", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Read(context.Background(), "/workspace/f", 10); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatal("missing data-plane operations")
	}
}

func TestLifecycleDoesNotRenewAndUsesBoundedCreate(t *testing.T) {
	var deleted bool
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method + " " + r.URL.Path {
		case "POST /sandboxes":
			var b map[string]any
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
				t.Fatal(err)
			}
			if b["timeout"] != float64(300) || b["autoPause"] != false || b["allow_internet_access"] != true || len(b["envVars"].(map[string]any)) != 0 {
				t.Fatalf("unsafe create: %v", b)
			}
			if b["metadata"].(map[string]any)["polyagent_owner"] != "test-deploy" || r.Header.Get("X-API-Key") != "fixture-key" {
				t.Fatal("missing ownership/auth")
			}
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4","envdAccessToken":"fixture-token"}`), nil
		case "POST /filesystem.Filesystem/MakeDir":
			return reply(200, `{}`), nil
		case "GET /sandboxes/sb-1":
			return reply(200, `{"sandboxID":"sb-1"}`), nil
		case "POST /process.Process/Start":
			return commandReply(2), nil
		case "DELETE /sandboxes/sb-1":
			deleted = true
			return reply(204, ""), nil
		default:
			t.Errorf("unexpected request (must not reconnect/renew): %s %s", r.Method, r.URL.Path)
			return reply(500, ""), nil
		}
	})
	ctx := context.Background()
	sb, err := c.Create(ctx, "session-1", "base", 300*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	attached, err := c.Connect(ctx, sb.ID())
	if err != nil {
		t.Fatal(err)
	}
	result, err := attached.Run(ctx, "exit 2", time.Second)
	if err != nil || result.ExitCode != 2 || result.Stdout != "hi" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if err := attached.Kill(ctx); err != nil || !deleted {
		t.Fatalf("cleanup=%v deleted=%v", err, deleted)
	}
}

func TestInternetAccessCanBeDisabled(t *testing.T) {
	disabled := false
	c, err := New(Config{APIKey: "fixture-key", Region: "cn-hangzhou", Owner: "test-deploy", AllowInternetAccess: &disabled, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost && r.URL.Path == "/filesystem.Filesystem/MakeDir" {
			return reply(200, `{}`), nil
		}
		if r.Method != http.MethodPost || r.URL.Path != "/sandboxes" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body["allow_internet_access"] != false {
			t.Fatalf("allow_internet_access = %v, want false", body["allow_internet_access"])
		}
		return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create(context.Background(), "session-1", "base", time.Minute); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidTTLDoesNotCreate(t *testing.T) {
	c := fixture(t, func(*http.Request) (*http.Response, error) {
		t.Error("unexpected cloud request")
		return reply(500, ""), nil
	})
	for _, ttl := range []time.Duration{0, -time.Second, 301 * time.Second} {
		if _, err := c.Create(context.Background(), "s", "base", ttl); !errors.Is(err, sessioncube.ErrInvalid) {
			t.Fatalf("TTL %v: %v", ttl, err)
		}
	}
}

func TestFailedInitializationDestroysInstance(t *testing.T) {
	killed := false
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == "DELETE" {
			killed = true
			return reply(204, ""), nil
		}
		if r.URL.Path == "/sandboxes" {
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
		}
		return reply(500, `{"message":"failure"}`), nil
	})
	if _, err := c.Create(context.Background(), "s", "base", time.Minute); err == nil || !killed {
		t.Fatalf("err=%v killed=%v", err, killed)
	}
}

func TestListIgnoresOtherOwnersAndFailsClosedAfterRestart(t *testing.T) {
	body := `[{"sandboxID":"foreign","metadata":{"polyagent_owner":"other","managed_agents_session_id":"s"}}]`
	c := fixture(t, func(*http.Request) (*http.Response, error) { return reply(200, body), nil })
	if list, err := c.List(context.Background()); err != nil || len(list) != 0 {
		t.Fatalf("list=%v err=%v", list, err)
	}
	body = `[{"sandboxID":"old","metadata":{"polyagent_owner":"test-deploy","managed_agents_session_id":"s"}}]`
	if _, err := c.List(context.Background()); err == nil {
		t.Fatal("must not silently reconnect or ignore untracked owned instance")
	}
}

func TestFilesBoundedAndBinarySafe(t *testing.T) {
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/sandboxes":
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
		case "/filesystem.Filesystem/MakeDir":
			return reply(200, `{}`), nil
		case "/files":
			if r.Method == "GET" {
				return reply(200, "a\x00bc"), nil
			}
			if r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Fatal("expected binary upload")
			}
			b, _ := io.ReadAll(r.Body)
			if string(b) != "a\x00b" {
				t.Fatalf("upload=%q", b)
			}
			return reply(200, `[{"name":"f","path":"/workspace/f","type":"file"}]`), nil
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			return reply(500, ""), nil
		}
	})
	sb, err := c.Create(context.Background(), "s", "base", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.Write(context.Background(), "/workspace/f", []byte("a\x00b")); err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Read(context.Background(), "/workspace/f", 3); !errors.Is(err, sessioncube.ErrLimit) {
		t.Fatalf("limit=%v", err)
	}
	if b, err := sb.Read(context.Background(), "/workspace/f", 4); err != nil || string(b) != "a\x00bc" {
		t.Fatalf("read=%q err=%v", b, err)
	}
}

func TestRunTimeoutDestroysSandbox(t *testing.T) {
	killed := false
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method + " " + r.URL.Path {
		case "POST /sandboxes":
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
		case "POST /filesystem.Filesystem/MakeDir":
			return reply(200, `{}`), nil
		case "DELETE /sandboxes/sb-1":
			killed = true
			return reply(204, ""), nil
		default:
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
	})
	sb, err := c.Create(context.Background(), "s", "base", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sb.Run(context.Background(), "sleep 99", time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || !killed {
		t.Fatalf("err=%v killed=%v", err, killed)
	}
}

func TestProviderErrorDoesNotLeakBody(t *testing.T) {
	c := fixture(t, func(*http.Request) (*http.Response, error) {
		return reply(403, `{"message":"secret-provider-body"}`), nil
	})
	_, err := c.Create(context.Background(), "s", "base", time.Minute)
	if err == nil || strings.Contains(err.Error(), "secret-provider-body") {
		t.Fatalf("unsafe error: %v", err)
	}
}

func TestRejectInvalidConfiguration(t *testing.T) {
	for _, cfg := range []Config{{}, {APIKey: "key", Region: "cn-hangzhou.evil", Owner: "test"}, {APIKey: "key", Region: "cn-hangzhou"}} {
		if _, err := New(cfg); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
}

func TestMissingWorkspaceFileMapsToNotFound(t *testing.T) {
	err := safeError(context.Background(), &e2b.FileNotFoundError{Message: "missing"})
	if !errors.Is(err, sessioncube.ErrNotFound) {
		t.Fatalf("missing file did not map to ErrNotFound: %v", err)
	}
}

func TestUncertainCreateBlocksFurtherSpend(t *testing.T) {
	calls := 0
	c := fixture(t, func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("connection lost after create")
	})
	_, _ = c.Create(context.Background(), "first", "base", time.Minute)
	_, err := c.Create(context.Background(), "second", "base", time.Minute)
	if calls != 1 || !errors.Is(err, sessioncube.ErrLimit) {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}
