// Package aliyun implements the session sandbox port for the bounded Alibaba pilot.
package aliyun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	e2b "github.com/aliyun-fc/e2b-go-sdk"
)

const ownerKey = "polyagent_owner"
const sessionKey = "managed_agents_session_id"

var sandboxIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

// Alibaba routes envd traffic by the instance hostname, not E2B's shared
// sandbox gateway. Keep the SDK override fixed to exclude ambient endpoints,
// then route both Connect RPCs and file requests within the configured region.
type instanceTransport struct {
	base   http.RoundTripper
	domain string
}

func (t instanceTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == "sandbox."+t.domain {
		id := r.Header.Get("E2b-Sandbox-Id")
		if !sandboxIDPattern.MatchString(id) {
			return nil, sessioncube.ErrInvalid
		}
		r = r.Clone(r.Context())
		r.URL.Host = strconv.Itoa(e2b.EnvdPort) + "-" + id + "." + t.domain
		r.Host = r.URL.Host
	}
	return t.base.RoundTrip(r)
}

type Config struct {
	APIKey, Region, Owner string
	// AllowInternetAccess controls outbound Internet access for new sandboxes.
	// A nil value keeps the platform default: Internet access is allowed.
	AllowInternetAccess *bool
	// Transport is the external HTTP boundary; nil uses the standard transport.
	Transport http.RoundTripper
}

type Client struct {
	sdk           *e2b.Client
	owner         string
	allowInternet bool
	mu            sync.Mutex
	active        map[string]*sandbox
	createBlocked bool
	recovered     map[string]string
}

func New(cfg Config) (*Client, error) {
	if cfg.APIKey == "" || !regexp.MustCompile(`^[a-z]+-[a-z]+(-[0-9]+)?$`).MatchString(cfg.Region) || !regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`).MatchString(cfg.Owner) {
		return nil, fmt.Errorf("%w: Alibaba API key, region and deployment owner are required", sessioncube.ErrInvalid)
	}
	domain := cfg.Region + ".sandbox.aliyuncs.com"
	base := cfg.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	httpClient := &http.Client{Transport: instanceTransport{base: base, domain: domain}, Timeout: 40 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	sdk, err := e2b.NewClient(func(c *e2b.Config) {
		// Override ambient E2B configuration, including debug and access tokens.
		*c = e2b.Config{APIKey: cfg.APIKey, APIURL: "https://api." + domain, Domain: domain,
			SandboxURLOverride: "https://sandbox." + domain, RequestTimeout: 15 * time.Second, HTTPClient: httpClient}
	})
	if err != nil {
		return nil, err
	}
	allowInternet := true
	if cfg.AllowInternetAccess != nil {
		allowInternet = *cfg.AllowInternetAccess
	}
	return &Client{sdk: sdk, owner: cfg.Owner, allowInternet: allowInternet, active: make(map[string]*sandbox)}, nil
}

func (c *Client) Create(ctx context.Context, sessionID, template string, ttl time.Duration) (sessioncube.Sandbox, error) {
	return c.create(ctx, sessionID, template, ttl, false)
}

func (c *Client) create(ctx context.Context, sessionID, template string, ttl time.Duration, persistent bool) (sessioncube.Sandbox, error) {
	if ttl < time.Second || ttl > 300*time.Second || sessionID == "" || template == "" {
		return nil, sessioncube.ErrInvalid
	}
	if !persistent {
		c.mu.Lock()
		if c.createBlocked {
			c.mu.Unlock()
			return nil, sessioncube.ErrLimit
		}
		// The disposable pilot uses a process-local guard. Managed creates use
		// the controller's durable allocation and its inventory reconciliation.
		c.createBlocked = true
		c.mu.Unlock()
	}
	opts := []e2b.SandboxCreateOption{e2b.WithTemplate(template), e2b.WithTimeout(int(ttl / time.Second)),
		e2b.WithMetadata(map[string]string{ownerKey: c.owner, sessionKey: sessionID}), e2b.WithInternetAccess(c.allowInternet)}
	if persistent {
		opts = append(opts, e2b.WithLifecycle(e2b.SandboxLifecycle{OnTimeout: "pause", AutoResume: false}))
	}
	sb, err := c.sdk.CreateSandbox(ctx, opts...)
	if err != nil {
		return nil, safeError(ctx, err)
	}
	if sb.SandboxID() == "" {
		return nil, sessioncube.ErrUnready
	}
	if _, err = sb.Files.MakeDir(ctx, "/workspace", e2b.WithFileUser("root")); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, killErr := sb.Kill(cleanup)
		cancel()
		if killErr != nil {
			return nil, fmt.Errorf("Alibaba workspace initialization and cleanup failed; instance TTL remains active")
		}
		if !persistent {
			c.mu.Lock()
			c.createBlocked = false
			c.mu.Unlock()
		}
		return nil, safeError(ctx, err)
	}
	result := &sandbox{sdk: sb, client: c, persistent: persistent}
	c.mu.Lock()
	c.active[sb.SandboxID()] = result
	if !persistent {
		c.createBlocked = false
	}
	c.mu.Unlock()
	return result, nil
}

// Connect deliberately does not call the SDK's renewing/resuming connect endpoint.
// Untracked instances fail closed; restart recovery is not supported in this pilot.
func (c *Client) Connect(ctx context.Context, id string) (sessioncube.Sandbox, error) {
	c.mu.Lock()
	sb := c.active[id]
	session := c.recovered[id]
	c.mu.Unlock()
	if sb == nil {
		if session != "" {
			state, end, err := c.InspectManaged(ctx, id, session)
			if err != nil {
				return nil, err
			}
			lease := min(300*time.Second, time.Until(end).Truncate(time.Second))
			if state != "running" || lease < time.Second {
				return nil, sessioncube.ErrUnready
			}
			return c.ResumeManaged(ctx, id, session, lease)
		}
		return nil, sessioncube.ErrUnready
	}
	if _, err := c.sdk.GetSandboxInfo(ctx, id); err != nil {
		return nil, safeError(ctx, err)
	}
	return sb, nil
}

func (c *Client) List(ctx context.Context) (map[string]string, error) {
	result := make(map[string]string)
	token := ""
	seen := make(map[string]bool)
	for {
		page, err := c.sdk.ListSandboxes(ctx, &e2b.SandboxQuery{Metadata: map[string]string{ownerKey: c.owner}}, 100, token)
		if err != nil {
			return nil, safeError(ctx, err)
		}
		for _, item := range page.Items {
			if item.Metadata[ownerKey] != c.owner {
				continue
			}
			sessionID := item.Metadata[sessionKey]
			if sessionID == "" || item.SandboxID == "" {
				return nil, sessioncube.ErrUnready
			}
			c.mu.Lock()
			known := c.active[item.SandboxID] != nil
			c.mu.Unlock()
			if !known {
				return nil, fmt.Errorf("%w: untracked Alibaba instance; wait for its TTL before restarting the pilot", sessioncube.ErrUnready)
			}
			if prior := result[sessionID]; prior != "" && prior != item.SandboxID {
				return nil, sessioncube.ErrUnready
			}
			result[sessionID] = item.SandboxID
		}
		if !page.HasNext {
			return result, nil
		}
		if seen[page.NextToken] {
			return nil, sessioncube.ErrUnready
		}
		seen[page.NextToken] = true
		token = page.NextToken
	}
}

type sandbox struct {
	sdk        *e2b.Sandbox
	client     *Client
	persistent bool
}

func (s *sandbox) ID() string { return s.sdk.SandboxID() }
func (s *sandbox) Run(ctx context.Context, command string, timeout time.Duration) (sessioncube.CommandResult, error) {
	if timeout <= 0 || timeout > 30*time.Second {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := s.sdk.Commands.Run(ctx, command, e2b.WithCommandCwd("/workspace"), e2b.WithCommandUser("root"), e2b.WithCommandTimeout(timeout))
	var exitErr *e2b.CommandExitError
	if err != nil && !errors.As(err, &exitErr) {
		// A canceled HTTP stream does not prove the remote process stopped.
		// Destroy the entire disposable pilot workspace on uncertain execution.
		if !s.persistent {
			cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
			_ = s.Kill(cleanup)
			done()
		}
		return sessioncube.CommandResult{}, safeError(ctx, err)
	}
	return sessioncube.CommandResult{ExitCode: result.ExitCode, Stdout: result.Stdout, Stderr: result.Stderr}, nil
}
func (s *sandbox) Read(ctx context.Context, p string, maxBytes int) ([]byte, error) {
	if maxBytes < 0 {
		return nil, sessioncube.ErrInvalid
	}
	reader, err := s.sdk.Files.ReadStream(ctx, p, e2b.WithFileUser("root"))
	if err != nil {
		return nil, safeError(ctx, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, int64(maxBytes)+1))
	if len(data) > maxBytes {
		return nil, sessioncube.ErrLimit
	}
	return data, safeError(ctx, err)
}
func (s *sandbox) Write(ctx context.Context, p string, data []byte) error {
	if _, err := s.sdk.Files.MakeDir(ctx, path.Dir(p), e2b.WithFileUser("root")); err != nil {
		return safeError(ctx, err)
	}
	_, err := s.sdk.Files.WriteBytes(ctx, p, data, e2b.WithFileUser("root"))
	return safeError(ctx, err)
}
func (s *sandbox) Kill(ctx context.Context) error {
	_, err := s.sdk.Kill(ctx)
	if err == nil {
		s.client.mu.Lock()
		delete(s.client.active, s.ID())
		s.client.mu.Unlock()
	}
	return safeError(ctx, err)
}

// Do not expose provider response bodies, signed URLs or credentials over gRPC.
func safeError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var missing *e2b.NotFoundError
	var missingFile *e2b.FileNotFoundError
	var gone *e2b.SandboxNotFoundError
	if errors.As(err, &missing) || errors.As(err, &missingFile) || errors.As(err, &gone) {
		return sessioncube.ErrNotFound
	}
	return fmt.Errorf("Alibaba sandbox request failed")
}
