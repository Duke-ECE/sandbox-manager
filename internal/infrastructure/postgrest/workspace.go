package postgrest

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type WorkspaceStore struct {
	endpoint, key string
	client        *http.Client
}

func NewWorkspaceStore(endpoint, key string, client *http.Client) (*WorkspaceStore, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || key == "" {
		return nil, sessioncube.ErrInvalid
	}
	loopback := u.Hostname() == "localhost"
	if ip := net.ParseIP(u.Hostname()); ip != nil {
		loopback = ip.IsLoopback()
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return nil, sessioncube.ErrInvalid
	}
	copyClient := http.Client{Timeout: 15 * time.Second}
	if client != nil {
		copyClient = *client
	}
	if copyClient.Timeout <= 0 {
		copyClient.Timeout = 15 * time.Second
	}
	copyClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &WorkspaceStore{endpoint: strings.TrimRight(endpoint, "/") + "/rest/v1/sandbox_workspace_states", key: key, client: &copyClient}, nil
}

func scoped(key sessioncube.WorkspaceKey) url.Values {
	return url.Values{"deployment_id": {"eq." + key.DeploymentID}, "session_id": {"eq." + key.SessionID}, "owner_id": {"eq." + key.OwnerID}}
}

func (s *WorkspaceStore) Load(ctx context.Context, key sessioncube.WorkspaceKey) (sessioncube.WorkspaceDocument, error) {
	if err := key.Validate(); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	q := scoped(key)
	q.Set("limit", "1")
	rows, err := s.request(ctx, "GET", q, nil)
	if err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if len(rows) == 0 {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrNotFound
	}
	if len(rows) != 1 || rows[0].WorkspaceKey != key {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrUnready
	}
	return rows[0], nil
}

func (s *WorkspaceStore) CompareAndSwap(ctx context.Context, key sessioncube.WorkspaceKey, revision int64, state sessioncube.WorkspaceState) (sessioncube.WorkspaceDocument, error) {
	if err := sessioncube.ValidateWorkspaceWrite(key, revision, state); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	method := "POST"
	q := url.Values{}
	var body any = sessioncube.WorkspaceDocument{WorkspaceKey: key, Revision: 1, State: state}
	if revision > 0 {
		method = "PATCH"
		q = scoped(key)
		q.Set("revision", "eq."+strconv.FormatInt(revision, 10))
		body = struct {
			Revision int64                      `json:"revision"`
			State    sessioncube.WorkspaceState `json:"state"`
		}{revision + 1, state}
	}
	rows, err := s.request(ctx, method, q, body)
	if err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if len(rows) == 0 {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrConflict
	}
	if len(rows) != 1 || rows[0].WorkspaceKey != key || rows[0].Revision != revision+1 {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrUnready
	}
	return rows[0], nil
}

func (s *WorkspaceStore) ReserveWorkspace(ctx context.Context, key sessioncube.WorkspaceKey, revision int64, state sessioncube.WorkspaceState) (sessioncube.WorkspaceDocument, error) {
	if err := sessioncube.ValidateWorkspaceReservation(key, revision, state); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	payload := map[string]any{
		"p_deployment": key.DeploymentID, "p_session": key.SessionID, "p_owner": key.OwnerID,
		"p_revision": revision, "p_state": state,
	}
	var rows []sessioncube.WorkspaceDocument
	if err := s.directoryRequest(ctx, http.MethodPost, "rpc/reserve_sandbox_workspace", nil, payload, &rows); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if len(rows) != 1 || rows[0].WorkspaceKey != key || rows[0].Revision != revision+1 ||
		rows[0].State.AllocationID != state.AllocationID || rows[0].State.Validate() != nil {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrUnready
	}
	return rows[0], nil
}

func (s *WorkspaceStore) List(ctx context.Context, deployment, after string, limit int) ([]sessioncube.WorkspaceDocument, error) {
	if err := sessioncube.ValidateWorkspacePage(deployment, after, limit); err != nil {
		return nil, err
	}
	q := url.Values{"deployment_id": {"eq." + deployment}, "order": {"session_id.asc"}, "limit": {strconv.Itoa(limit)}}
	if after != "" {
		q.Set("session_id", "gt."+after)
	}
	rows, err := s.request(ctx, "GET", q, nil)
	if err != nil {
		return nil, err
	}
	if len(rows) > limit {
		return nil, sessioncube.ErrUnready
	}
	prior := after
	for _, row := range rows {
		if row.DeploymentID != deployment || row.SessionID <= prior {
			return nil, sessioncube.ErrUnready
		}
		prior = row.SessionID
	}
	return rows, nil
}

func (s *WorkspaceStore) request(ctx context.Context, method string, q url.Values, body any) ([]sessioncube.WorkspaceDocument, error) {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil || len(data) > 65536 {
			return nil, sessioncube.ErrInvalid
		}
	}
	endpoint := s.endpoint
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, sessioncube.ErrInvalid
	}
	req.Header.Set("apikey", s.key)
	req.Header.Set("Authorization", "Bearer "+s.key)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Prefer", "return=representation")
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, sessioncube.ErrUnready
	}
	defer resp.Body.Close()
	if resp.StatusCode == 409 && method != "GET" {
		return nil, sessioncube.ErrConflict
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, sessioncube.ErrUnready
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	if err != nil || len(payload) > 8<<20 {
		return nil, sessioncube.ErrUnready
	}
	var rows []sessioncube.WorkspaceDocument
	if err = json.Unmarshal(payload, &rows); err != nil || rows == nil {
		return nil, sessioncube.ErrUnready
	}
	for _, row := range rows {
		if row.WorkspaceKey.Validate() != nil || row.Revision < 1 || row.Revision > sessioncube.MaxWorkspaceRevision || row.State.Validate() != nil {
			return nil, sessioncube.ErrUnready
		}
	}
	return rows, nil
}
