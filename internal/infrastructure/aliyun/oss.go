package aliyun

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"io/fs"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
)

type ArchiveConfig struct {
	Region, Bucket, Prefix, AccessKeyID, AccessKeySecret string
	Transport                                            http.RoundTripper
}
type ArchiveStore struct {
	client         *oss.Client
	bucket, prefix string
}

func NewArchiveStore(cfg ArchiveConfig) (*ArchiveStore, error) {
	if !regexp.MustCompile(`^[a-z]+-[a-z]+(-[0-9]+)?$`).MatchString(cfg.Region) ||
		!regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`).MatchString(cfg.Bucket) ||
		cfg.AccessKeyID == "" || cfg.AccessKeySecret == "" ||
		!strings.HasSuffix(cfg.Prefix, "/") || !safeObjectPath(strings.TrimSuffix(cfg.Prefix, "/")) {
		return nil, sessioncube.ErrInvalid
	}
	httpClient := &http.Client{Transport: cfg.Transport, Timeout: 120 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := oss.NewClient(oss.LoadDefaultConfig().WithRegion(cfg.Region).
		WithEndpoint("https://oss-" + cfg.Region + ".aliyuncs.com").WithRetryMaxAttempts(1).
		WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.AccessKeySecret)).WithHttpClient(httpClient))
	return &ArchiveStore{client: client, bucket: cfg.Bucket, prefix: cfg.Prefix}, nil
}

func safeObjectPath(key string) bool {
	return fs.ValidPath(key) && key != "." && len(key) <= 1024 &&
		regexp.MustCompile(`^[a-zA-Z0-9_./-]+$`).MatchString(key)
}
func (s *ArchiveStore) validKey(key string) bool {
	return safeObjectPath(key) && strings.HasPrefix(key, s.prefix) && len(key) > len(s.prefix)
}

// Save only succeeds after a complete read-back and trusted digest validation.
// It never overwrites an existing version and never commits database metadata.
// A timeout leaves an uncertain orphan, not permission to destroy the workspace.
func (s *ArchiveStore) Save(ctx context.Context, key string, archive sessioncube.WorkspaceArchive, limits sessioncube.ArchiveLimits) error {
	if !s.validKey(key) {
		return sessioncube.ErrInvalid
	}
	if _, err := sessioncube.DecodeWorkspace(archive, limits); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, &oss.PutObjectRequest{Bucket: oss.Ptr(s.bucket), Key: oss.Ptr(key),
		Body: bytes.NewReader(archive.Data), ForbidOverwrite: oss.Ptr("true"), ContentType: oss.Ptr("application/zip")})
	if err != nil {
		return archiveError(ctx)
	}
	_, err = s.Load(ctx, key, archive.SHA256, limits)
	return err
}

func (s *ArchiveStore) Load(ctx context.Context, key, digest string, limits sessioncube.ArchiveLimits) ([]sessioncube.WorkspaceFile, error) {
	if !s.validKey(key) {
		return nil, sessioncube.ErrInvalid
	}
	// Validate caller bounds before arithmetic, allocation or network access.
	if _, err := sessioncube.EncodeWorkspace(nil, limits); err != nil {
		return nil, err
	}
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != 32 || strings.ToLower(digest) != digest {
		return nil, sessioncube.ErrInvalid
	}
	response, err := s.client.GetObject(ctx, &oss.GetObjectRequest{Bucket: oss.Ptr(s.bucket), Key: oss.Ptr(key)})
	if err != nil {
		return nil, archiveError(ctx)
	}
	defer response.Body.Close()
	max := limits.MaxBytes + int64(limits.MaxFiles)*1024 + 1024
	data, err := io.ReadAll(io.LimitReader(response.Body, max+1))
	if err != nil {
		return nil, archiveError(ctx)
	}
	if int64(len(data)) > max {
		return nil, sessioncube.ErrLimit
	}
	return sessioncube.DecodeWorkspace(sessioncube.WorkspaceArchive{Data: data, SHA256: digest}, limits)
}

func archiveError(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return sessioncube.ErrUnready
}

func (s *ArchiveStore) PutUpload(ctx context.Context, key string, data []byte) error {
	key = s.prefix + "incoming/" + key
	if !s.validKey(key) {
		return sessioncube.ErrInvalid
	}
	_, err := s.client.PutObject(ctx, &oss.PutObjectRequest{Bucket: oss.Ptr(s.bucket), Key: oss.Ptr(key), Body: bytes.NewReader(data), ContentType: oss.Ptr("application/octet-stream")})
	if err != nil {
		return archiveError(ctx)
	}
	return nil
}

func (s *ArchiveStore) GetUpload(ctx context.Context, key string, limit int64) ([]byte, error) {
	key = s.prefix + "incoming/" + key
	if !s.validKey(key) || limit < 0 || limit > 1<<20 {
		return nil, sessioncube.ErrInvalid
	}
	res, err := s.client.GetObject(ctx, &oss.GetObjectRequest{Bucket: oss.Ptr(s.bucket), Key: oss.Ptr(key)})
	if err != nil {
		return nil, archiveError(ctx)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, archiveError(ctx)
	}
	if int64(len(data)) > limit {
		return nil, sessioncube.ErrLimit
	}
	return data, nil
}

func (s *ArchiveStore) DeleteUpload(ctx context.Context, key string) error {
	key = s.prefix + "incoming/" + key
	if !s.validKey(key) {
		return sessioncube.ErrInvalid
	}
	_, err := s.client.DeleteObject(ctx, &oss.DeleteObjectRequest{Bucket: oss.Ptr(s.bucket), Key: oss.Ptr(key)})
	if err != nil {
		return archiveError(ctx)
	}
	return nil
}
