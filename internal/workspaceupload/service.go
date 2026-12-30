package workspaceupload

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	maxFiles   = 200
	maxFile    = 1 << 20 // Matches the current workspace archive's per-file limit.
	maxBatch   = 100 << 20
	stagingTTL = 24 * time.Hour
)

var (
	validPathSegment = regexp.MustCompile(`^[\pL\pN _().@+\[\],#&=~-]+$`)
	ErrConflict      = errors.New("upload state conflict")
	ErrUnavailable   = errors.New("workspace import unavailable")
)

type BlobStore interface {
	PutUpload(context.Context, string, []byte) error
	GetUpload(context.Context, string, int64) ([]byte, error)
	DeleteUpload(context.Context, string) error
}

type ImportFunc func(ctx context.Context, owner, session, batch string, files []File, fetch func(File) ([]byte, error)) error

type File struct {
	ID       string `json:"id"`
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	Uploaded bool   `json:"uploaded"`
	Digest   string `json:"digest,omitempty"`
}

type Batch struct {
	ID       string    `json:"id"`
	Files    []File    `json:"files"`
	Expires  time.Time `json:"expires"`
	Session  string    `json:"session,omitempty"`
	Imported bool      `json:"imported,omitempty"`
}

type Service struct {
	root     string
	token    [32]byte
	blobs    BlobStore
	doImport ImportFunc
	locks    [64]sync.Mutex
}

func New(root, token string, blobs BlobStore, importer ImportFunc) (*Service, error) {
	if root == "" || len(token) < 24 || blobs == nil || importer == nil {
		return nil, errors.New("upload service requires storage, importer, and a dedicated token")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	return &Service{root: root, token: sha256.Sum256([]byte("Bearer " + token)), blobs: blobs, doImport: importer}, nil
}

func (s *Service) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /api/uploads", s.owner(s.create))
	m.HandleFunc("GET /api/uploads/{batch}", s.owner(s.status))
	m.HandleFunc("PUT /api/uploads/{batch}/files/{item}", s.owner(s.put))
	m.HandleFunc("DELETE /api/uploads/{batch}", s.owner(s.remove))
	m.HandleFunc("POST /internal/uploads/{batch}/import", s.owner(s.importBatch))
	return m
}

func safeID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.String() == id
}

func (s *Service) owner(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		digest := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		owner := r.Header.Get("X-PolyAgent-Owner")
		if subtle.ConstantTimeCompare(s.token[:], digest[:]) != 1 || !safeID(owner) {
			fail(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next(w, r, owner)
	}
}

func fail(w http.ResponseWriter, code int, message string) {
	respond(w, code, map[string]string{"error": message})
}
func respond(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func canonicalPath(name string) bool {
	if !fs.ValidPath(name) || name == "." || len(name) > 512 {
		return false
	}
	parts := strings.Split(name, "/")
	if len(parts) > 16 {
		return false
	}
	for _, part := range parts {
		if len(part) > 120 || !validPathSegment.MatchString(part) || strings.TrimSpace(part) != part || strings.HasSuffix(part, ".") || strings.EqualFold(part, ".git") {
			return false
		}
	}
	return true
}

func validateFiles(files []File) bool {
	if len(files) == 0 || len(files) > maxFiles {
		return false
	}
	var total int64
	var pathBytes int
	paths := make(map[string]bool, len(files))
	for _, file := range files {
		key := strings.ToLower(file.Path)
		if !canonicalPath(file.Path) || file.Size < 0 || file.Size > maxFile || paths[key] {
			return false
		}
		paths[key] = true
		total += file.Size
		pathBytes += len(file.Path)
	}
	for key := range paths {
		for parent := path.Dir(key); parent != "."; parent = path.Dir(parent) {
			if paths[parent] {
				return false
			}
		}
	}
	return total <= maxBatch && pathBytes <= 32<<10
}

func (s *Service) lock(owner string) func() {
	sum := sha256.Sum256([]byte(owner))
	m := &s.locks[int(sum[0])%len(s.locks)]
	m.Lock()
	return m.Unlock
}

func (s *Service) filename(owner, id string) string { return filepath.Join(s.root, owner, id+".json") }
func objectKey(owner, batch, item string) string    { return owner + "/" + batch + "/" + item }

func (s *Service) save(owner string, batch Batch) error {
	dir := filepath.Join(s.root, owner)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".batch-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	writeErr := json.NewEncoder(tmp).Encode(batch)
	if writeErr == nil {
		writeErr = tmp.Sync()
	}
	if err := errors.Join(writeErr, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), s.filename(owner, batch.ID))
}

func (s *Service) read(owner, id string) (Batch, error) {
	var batch Batch
	if !safeID(id) {
		return batch, fs.ErrNotExist
	}
	data, err := os.ReadFile(s.filename(owner, id))
	if err != nil {
		return batch, err
	}
	if err := json.Unmarshal(data, &batch); err != nil {
		return batch, err
	}
	return batch, nil
}

func (s *Service) load(w http.ResponseWriter, r *http.Request, owner string) (Batch, bool) {
	batch, err := s.read(owner, r.PathValue("batch"))
	if errors.Is(err, fs.ErrNotExist) || err == nil && !time.Now().Before(batch.Expires) {
		fail(w, http.StatusNotFound, "upload batch not found or expired")
		return Batch{}, false
	}
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "upload metadata unavailable")
		return Batch{}, false
	}
	return batch, true
}

func public(batch Batch) any {
	type publicFile struct {
		ID       string `json:"id"`
		Path     string `json:"path"`
		Size     int64  `json:"size"`
		Uploaded bool   `json:"uploaded"`
	}
	files := make([]publicFile, 0, len(batch.Files))
	for _, file := range batch.Files {
		files = append(files, publicFile{file.ID, file.Path, file.Size, file.Uploaded})
	}
	return struct {
		ID    string       `json:"id"`
		Files []publicFile `json:"files"`
	}{batch.ID, files}
}

func (s *Service) create(w http.ResponseWriter, r *http.Request, owner string) {
	var req struct {
		Files []File `json:"files"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&req) != nil || !validateFiles(req.Files) {
		fail(w, http.StatusBadRequest, "invalid upload paths, or limits exceeded (200 files, 1 MiB per file, 100 MiB per batch)")
		return
	}
	defer s.lock(owner)()
	entries, err := os.ReadDir(filepath.Join(s.root, owner))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		fail(w, http.StatusServiceUnavailable, "upload metadata unavailable")
		return
	}
	now := time.Now()
	batch := Batch{ID: uuid.NewString(), Expires: now.Add(stagingTTL)}
	active, retained := 0, 0
	var retainedBytes int64
	for _, entry := range entries {
		b, err := s.read(owner, strings.TrimSuffix(entry.Name(), ".json"))
		if err == nil && now.Before(b.Expires) {
			retained++
			if !b.Imported {
				active++
			}
			for _, file := range b.Files {
				retainedBytes += file.Size
			}
		}
	}
	for _, file := range req.Files {
		retainedBytes += file.Size
	}
	if active >= 5 || retained >= 100 || retainedBytes > 500<<20 {
		fail(w, http.StatusTooManyRequests, "upload staging limit reached")
		return
	}
	for i, file := range req.Files {
		batch.Files = append(batch.Files, File{ID: strconv.Itoa(i), Path: file.Path, Size: file.Size})
	}
	if s.save(owner, batch) != nil {
		fail(w, http.StatusServiceUnavailable, "could not stage upload")
		return
	}
	respond(w, http.StatusCreated, public(batch))
}

func (s *Service) status(w http.ResponseWriter, r *http.Request, owner string) {
	defer s.lock(owner)()
	if batch, ok := s.load(w, r, owner); ok {
		respond(w, http.StatusOK, public(batch))
	}
}

func (s *Service) put(w http.ResponseWriter, r *http.Request, owner string) {
	defer s.lock(owner)()
	batch, ok := s.load(w, r, owner)
	if !ok {
		return
	}
	item := r.PathValue("item")
	index, err := strconv.Atoi(item)
	if err != nil || index < 0 || index >= len(batch.Files) || batch.Files[index].ID != item {
		fail(w, http.StatusNotFound, "file not found")
		return
	}
	if batch.Session != "" {
		fail(w, http.StatusConflict, "upload is already bound")
		return
	}
	file := &batch.Files[index]
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, file.Size))
	if err != nil || int64(len(data)) != file.Size {
		fail(w, http.StatusBadRequest, "file size differs from the manifest")
		return
	}
	digest := sha256.Sum256(data)
	sum := hex.EncodeToString(digest[:])
	if file.Uploaded {
		if file.Digest != sum {
			fail(w, http.StatusConflict, "a different file is already staged")
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if s.blobs.PutUpload(r.Context(), objectKey(owner, batch.ID, file.ID), data) != nil {
		fail(w, http.StatusServiceUnavailable, "file staging failed")
		return
	}
	file.Uploaded = true
	file.Digest = sum
	if s.save(owner, batch) != nil {
		fail(w, http.StatusServiceUnavailable, "upload state could not be saved")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) delete(ctx context.Context, owner string, batch Batch) error {
	for _, file := range batch.Files {
		if err := s.blobs.DeleteUpload(ctx, objectKey(owner, batch.ID, file.ID)); err != nil {
			return err
		}
	}
	return os.Remove(s.filename(owner, batch.ID))
}

func (s *Service) remove(w http.ResponseWriter, r *http.Request, owner string) {
	defer s.lock(owner)()
	batch, ok := s.load(w, r, owner)
	if !ok {
		return
	}
	if batch.Session != "" {
		fail(w, http.StatusConflict, "upload is already bound")
		return
	}
	if s.delete(r.Context(), owner, batch) != nil {
		fail(w, http.StatusServiceUnavailable, "upload cleanup failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) importBatch(w http.ResponseWriter, r *http.Request, owner string) {
	defer s.lock(owner)()
	batch, ok := s.load(w, r, owner)
	if !ok {
		return
	}
	var req struct {
		Session string `json:"session_id"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req) != nil ||
		!regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`).MatchString(req.Session) {
		fail(w, http.StatusBadRequest, "invalid session")
		return
	}
	if batch.Session != "" && batch.Session != req.Session {
		fail(w, http.StatusConflict, "upload belongs to a different session")
		return
	}
	for _, file := range batch.Files {
		if !file.Uploaded {
			fail(w, http.StatusConflict, "upload is incomplete")
			return
		}
	}
	if batch.Session == "" {
		batch.Session = req.Session
		if s.save(owner, batch) != nil {
			fail(w, http.StatusServiceUnavailable, "could not bind upload")
			return
		}
	}
	err := s.doImport(r.Context(), owner, req.Session, batch.ID, batch.Files, func(file File) ([]byte, error) {
		data, err := s.blobs.GetUpload(r.Context(), objectKey(owner, batch.ID, file.ID), file.Size)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		if int64(len(data)) != file.Size || hex.EncodeToString(sum[:]) != file.Digest {
			return nil, ErrUnavailable
		}
		return data, nil
	})
	if err != nil {
		if errors.Is(err, ErrConflict) {
			fail(w, http.StatusConflict, "workspace cannot import this batch right now")
		} else {
			fail(w, http.StatusServiceUnavailable, "workspace import failed")
		}
		return
	}
	batch.Imported = true
	if s.save(owner, batch) != nil {
		fail(w, http.StatusServiceUnavailable, "could not record completed import")
		return
	}
	paths := make([]string, 0, len(batch.Files))
	attachments := make([]struct {
		Name string `json:"name"`
		Path string `json:"path"`
		Size int64  `json:"size"`
	}, 0, len(batch.Files))
	for _, file := range batch.Files {
		resolved := "/workspace/uploads/" + batch.ID + "/" + file.Path
		paths = append(paths, resolved)
		attachments = append(attachments, struct {
			Name string `json:"name"`
			Path string `json:"path"`
			Size int64  `json:"size"`
		}{Name: file.Path, Path: resolved, Size: file.Size})
	}
	respond(w, http.StatusOK, map[string]any{"paths": paths, "attachments": attachments})
}

func (s *Service) Expire(ctx context.Context) {
	owners, err := os.ReadDir(s.root)
	if err != nil {
		return
	}
	for _, owner := range owners {
		if ctx.Err() != nil {
			return
		}
		if !owner.IsDir() || !safeID(owner.Name()) {
			continue
		}
		s.expireOwner(ctx, owner.Name())
	}
}

func (s *Service) expireOwner(ctx context.Context, owner string) {
	defer s.lock(owner)()
	entries, err := os.ReadDir(filepath.Join(s.root, owner))
	if err != nil {
		return
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		batch, err := s.read(owner, strings.TrimSuffix(entry.Name(), ".json"))
		if err == nil && !time.Now().Before(batch.Expires) {
			_ = s.delete(ctx, owner, batch)
		}
	}
}
