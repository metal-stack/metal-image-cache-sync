package oci

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
)

// ServeMetrics is notified about requests served by the registry.
type ServeMetrics interface {
	// IncrementOCICacheMiss is called if a manifest was requested which is not cached.
	IncrementOCICacheMiss()
	// IncrementOCIDownloads is called if an os image layer was served.
	IncrementOCIDownloads()
}

// Server is a read-only OCI distribution registry which serves the artifacts of the cache.
// Only pulling is supported: GET and HEAD of /v2/, manifests and blobs.
type Server struct {
	cache   *Cache
	metrics ServeMetrics
}

func NewServer(cache *Cache, metrics ServeMetrics) *Server {
	return &Server{cache: cache, metrics: metrics}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/v2/") {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "not found")
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeError(w, http.StatusMethodNotAllowed, "UNSUPPORTED", "this registry is read-only")
		return
	}

	w.Header().Set("Docker-Distribution-API-Version", "registry/2.0")

	if r.URL.Path == "/v2/" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/v2/")
	if repository, reference, ok := cutLast(path, "/manifests/"); ok {
		s.serve(w, r, repository, reference, true)
		return
	}
	if repository, reference, ok := cutLast(path, "/blobs/"); ok {
		s.serve(w, r, repository, reference, false)
		return
	}

	writeError(w, http.StatusNotFound, "NOT_FOUND", "not found")
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, repository, reference string, manifest bool) {
	ctx := r.Context()

	unknown := func(code, message string) {
		if manifest && s.metrics != nil {
			s.metrics.IncrementOCICacheMiss()
		}
		writeError(w, http.StatusNotFound, code, message)
	}

	ref := registry.Reference{Registry: "mirror", Repository: repository, Reference: reference}
	if err := ref.ValidateRepository(); err != nil {
		writeError(w, http.StatusBadRequest, "NAME_INVALID", "invalid repository name")
		return
	}
	if manifest {
		if err := ref.ValidateReference(); err != nil {
			writeError(w, http.StatusBadRequest, "MANIFEST_INVALID", "invalid reference")
			return
		}
	} else if _, err := ref.Digest(); err != nil {
		writeError(w, http.StatusBadRequest, "DIGEST_INVALID", "invalid digest")
		return
	}

	ok, err := s.cache.hasRepository(ctx, repository)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "UNKNOWN", err.Error())
		return
	}
	if !ok {
		unknown("NAME_UNKNOWN", "repository is not cached")
		return
	}

	desc, err := s.cache.resolve(ctx, repository, reference)
	if errors.Is(err, errdef.ErrNotFound) {
		if manifest {
			unknown("MANIFEST_UNKNOWN", "manifest is not cached")
		} else {
			unknown("BLOB_UNKNOWN", "blob is not cached")
		}
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "UNKNOWN", err.Error())
		return
	}

	f, err := os.Open(s.cache.blobPath(desc.Digest))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "UNKNOWN", "unable to open blob")
		return
	}
	defer func() {
		_ = f.Close()
	}()

	contentType := "application/octet-stream"
	if manifest {
		contentType = desc.MediaType
		if contentType == "" {
			contentType = ocispec.MediaTypeImageManifest
		}
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Docker-Content-Digest", desc.Digest.String())
	w.Header().Set("ETag", `"`+desc.Digest.String()+`"`)

	if !manifest && r.Method == http.MethodGet && s.metrics != nil && s.cache.isOSLayer(desc.Digest) {
		s.metrics.IncrementOCIDownloads()
	}

	http.ServeContent(w, r, "", modTime(f), f)
}

func modTime(f *os.File) time.Time {
	info, err := f.Stat()
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}

// cutLast cuts s around the last occurrence of sep.
func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}

type registryError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string][]registryError{
		"errors": {{Code: code, Message: message}},
	})
}
