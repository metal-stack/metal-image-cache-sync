package oci

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
)

// originHost is the registry host of the test origin, it is resolved to the test registry by the test client,
// because an origin with a port cannot be mirrored.
const originHost = "registry.test"

var testRetryPolicy = RetryPolicy{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}

// testOrigin is an in-memory registry which is reachable as registry.test.
type testOrigin struct {
	t      *testing.T
	client *auth.Client
}

// newTestOrigin starts an in-memory registry, handler may wrap the registry handler.
func newTestOrigin(t *testing.T, wrap func(http.Handler) http.Handler) *testOrigin {
	t.Helper()
	h := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &testOrigin{t: t, client: dialingClient(strings.TrimPrefix(srv.URL, "http://"))}
}

// dialingClient returns a client which connects to addr regardless of the requested host.
func dialingClient(addr string) *auth.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	return &auth.Client{
		Client: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return dialer.DialContext(ctx, network, addr)
				},
			},
		},
		Cache: auth.NewCache(),
	}
}

func (o *testOrigin) resolver() *Resolver {
	return NewResolver(slog.Default(),
		WithRetryPolicy(testRetryPolicy),
		WithClient(o.client, func(string) bool { return true }),
	)
}

func (o *testOrigin) repo(repository string) *remote.Repository {
	o.t.Helper()
	repo, err := remote.NewRepository(originHost + "/" + repository)
	require.NoError(o.t, err)
	repo.PlainHTTP = true
	repo.Client = o.client
	return repo
}

func push(t *testing.T, repo *remote.Repository, mediaType string, data []byte) ocispec.Descriptor {
	t.Helper()
	desc := ocispec.Descriptor{MediaType: mediaType, Digest: digest.FromBytes(data), Size: int64(len(data))}
	err := repo.Push(context.Background(), desc, bytes.NewReader(data))
	require.NoError(t, err)
	return desc
}

func pushJSON(t *testing.T, repo *remote.Repository, mediaType string, v any) ocispec.Descriptor {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return push(t, repo, mediaType, data)
}

// pushOSImage pushes an os image artifact like metal-images does and returns the manifest and os image layer.
func pushOSImage(t *testing.T, repo *remote.Repository, content string) (manifest, layer ocispec.Descriptor) {
	t.Helper()
	layer = push(t, repo, OSImageLayerMediaType, []byte(content))
	config := push(t, repo, ocispec.MediaTypeEmptyJSON, ocispec.DescriptorEmptyJSON.Data)
	manifest = pushJSON(t, repo, ocispec.MediaTypeImageManifest, ocispec.Manifest{
		Versioned:    specsVersioned,
		MediaType:    ocispec.MediaTypeImageManifest,
		ArtifactType: "application/vnd.metal-stack.os-image",
		Config:       config,
		Layers:       []ocispec.Descriptor{layer},
	})
	return manifest, layer
}

func tag(t *testing.T, repo *remote.Repository, desc ocispec.Descriptor, reference string) {
	t.Helper()
	require.NoError(t, repo.Tag(context.Background(), desc, reference))
}

// testMetrics records the metrics of the cache and the server.
type testMetrics struct {
	mu                sync.Mutex
	syncDownloadBytes int64
	syncDownloads     int
	cacheMisses       int
	downloads         int
}

func (m *testMetrics) AddOCISyncDownloadBytes(n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncDownloadBytes += n
}

func (m *testMetrics) IncrementOCISyncDownloadCount() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncDownloads++
}

func (m *testMetrics) IncrementOCICacheMiss() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cacheMisses++
}

func (m *testMetrics) IncrementOCIDownloads() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.downloads++
}

func newTestCache(t *testing.T, metrics *testMetrics) *Cache {
	t.Helper()
	c, err := NewCache(slog.Default(), t.TempDir(), testRetryPolicy, metrics)
	require.NoError(t, err)
	c.planOutput = io.Discard
	return c
}

// newTestServer serves the cache and returns a function which returns a repository of the mirror.
func newTestServer(t *testing.T, c *Cache, metrics *testMetrics) (string, func(repository string) *remote.Repository) {
	t.Helper()
	srv := httptest.NewServer(NewServer(c, metrics))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")
	return srv.URL, func(repository string) *remote.Repository {
		repo, err := remote.NewRepository(host + "/" + repository)
		require.NoError(t, err)
		repo.PlainHTTP = true
		return repo
	}
}
