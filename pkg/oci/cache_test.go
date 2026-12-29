package oci

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
)

var specsVersioned = specs.Versioned{SchemaVersion: 2}

const ubuntu = "oci://" + originHost + "/os/ubuntu:24.04"

func TestResolve(t *testing.T) {
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, layer := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	img, err := origin.resolver().Resolve(context.Background(), ubuntu)
	require.NoError(t, err)

	require.Equal(t, manifest.Digest, img.Root.Digest)
	require.Equal(t, "registry.test/os/ubuntu:24.04", img.Reference.StoreReference)
	require.Len(t, img.Blobs, 3, "manifest, config and layer")
	require.Equal(t, layer.Size, img.Blobs[layer.Digest])
	require.Equal(t, manifest.Size+layer.Size+int64(len(ocispec.DescriptorEmptyJSON.Data)), img.Size())

	byDigest, err := origin.resolver().Resolve(context.Background(), "oci://"+originHost+"/os/ubuntu@"+manifest.Digest.String())
	require.NoError(t, err)
	require.Equal(t, manifest.Digest, byDigest.Root.Digest)
	require.Equal(t, "registry.test/os/ubuntu@"+manifest.Digest.String(), byDigest.Reference.StoreReference)
}

func TestResolveImageIndex(t *testing.T) {
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	amd, _ := pushOSImage(t, repo, "amd64")
	amd.Platform = &ocispec.Platform{OS: "linux", Architecture: "amd64"}
	arm, _ := pushOSImage(t, repo, "arm64")
	arm.Platform = &ocispec.Platform{OS: "linux", Architecture: "arm64"}
	index := pushJSON(t, repo, ocispec.MediaTypeImageIndex, ocispec.Index{
		Versioned: specsVersioned,
		MediaType: ocispec.MediaTypeImageIndex,
		Manifests: []ocispec.Descriptor{amd, arm},
	})
	tag(t, repo, index, "24.04")

	img, err := origin.resolver().Resolve(context.Background(), ubuntu)
	require.NoError(t, err)
	require.Equal(t, index.Digest, img.Root.Digest)
	// index, two manifests, one shared config and two layers
	require.Len(t, img.Blobs, 6)
}

func TestResolveErrors(t *testing.T) {
	var requests atomic.Int32
	origin := newTestOrigin(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			h.ServeHTTP(w, r)
		})
	})

	_, err := origin.resolver().Resolve(context.Background(), "oci://"+originHost+"/os/ubuntu:missing")
	require.ErrorIs(t, err, errdef.ErrNotFound)
	require.Equal(t, int32(1), requests.Load(), "a missing image must not be retried")

	_, err = origin.resolver().Resolve(context.Background(), "oci://registry.test:5000/os/ubuntu:24.04")
	require.ErrorContains(t, err, "cannot be served by a mirror")
}

func TestResolveRetriesTransientErrors(t *testing.T) {
	var failures atomic.Int32
	failures.Store(2)
	origin := newTestOrigin(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/manifests/") && failures.Add(-1) >= 0 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	repo := origin.repo("os/ubuntu")
	manifest, _ := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	img, err := origin.resolver().Resolve(context.Background(), ubuntu)
	require.NoError(t, err)
	require.Equal(t, manifest.Digest, img.Root.Digest)
	require.Equal(t, int32(-1), failures.Load(), "expected two failed attempts before success")
}

func TestCacheSyncAndServe(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, layer := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	metrics := &testMetrics{}
	cache := newTestCache(t, metrics)
	_, mirror := newTestServer(t, cache, metrics)

	img, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))

	require.Equal(t, 1, metrics.syncDownloads)
	require.Equal(t, img.Size(), metrics.syncDownloadBytes)
	count, err := cache.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	// pull like metal-hammer does from <mirror>/<origin registry>/<repository>
	mirrored := mirror("registry.test/os/ubuntu")
	for _, ref := range []string{"24.04", manifest.Digest.String()} {
		desc, err := mirrored.Resolve(ctx, ref)
		require.NoError(t, err, ref)
		require.Equal(t, manifest.Digest, desc.Digest)
		require.Equal(t, ocispec.MediaTypeImageManifest, desc.MediaType)
	}

	got, err := content.FetchAll(ctx, mirrored, layer)
	require.NoError(t, err)
	require.Equal(t, "ubuntu 24.04", string(got))
	require.Equal(t, 1, metrics.downloads)

	// a second sync keeps the image
	img, err = origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))
	require.Equal(t, 1, metrics.syncDownloads)
}

func TestCacheSyncTagMoved(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	old, oldLayer := pushOSImage(t, repo, "old")
	tag(t, repo, old, "24.04")

	cache := newTestCache(t, &testMetrics{})
	img, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))

	current, currentLayer := pushOSImage(t, repo, "current")
	tag(t, repo, current, "24.04")

	img, err = origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))

	desc, err := cache.store.Resolve(ctx, "registry.test/os/ubuntu:24.04")
	require.NoError(t, err)
	require.Equal(t, current.Digest, desc.Digest)
	require.FileExists(t, cache.blobPath(currentLayer.Digest))

	// the blobs of the previous digest are removed with the next sync
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))
	require.NoFileExists(t, cache.blobPath(oldLayer.Digest))
	require.NoFileExists(t, cache.blobPath(old.Digest))
}

func TestCacheSyncRemovesImages(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, layer := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	metrics := &testMetrics{}
	cache := newTestCache(t, metrics)
	_, mirror := newTestServer(t, cache, metrics)

	img, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))
	require.FileExists(t, cache.blobPath(layer.Digest))

	require.NoError(t, cache.Sync(ctx, nil, false))
	require.NoFileExists(t, cache.blobPath(layer.Digest))
	require.NoFileExists(t, cache.blobPath(manifest.Digest))

	_, err = mirror("registry.test/os/ubuntu").Resolve(ctx, "24.04")
	require.ErrorIs(t, err, errdef.ErrNotFound)
	require.Equal(t, 1, metrics.cacheMisses)
	require.False(t, cache.isOSLayer(layer.Digest))
}

func TestCacheSyncDryRun(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, _ := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	cache := newTestCache(t, &testMetrics{})
	img, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, true))

	count, err := cache.Count(ctx)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestCacheSyncContinuesOnDownloadError(t *testing.T) {
	ctx := context.Background()
	var broken atomic.Bool
	origin := newTestOrigin(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if broken.Load() && strings.Contains(r.URL.Path, "/os/debian/blobs/") {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	debian := origin.repo("os/debian")
	d, _ := pushOSImage(t, debian, "debian 13")
	tag(t, debian, d, "13")
	ubuntuRepo := origin.repo("os/ubuntu")
	u, _ := pushOSImage(t, ubuntuRepo, "ubuntu 24.04")
	tag(t, ubuntuRepo, u, "24.04")

	debianImg, err := origin.resolver().Resolve(ctx, "oci://"+originHost+"/os/debian:13")
	require.NoError(t, err)
	ubuntuImg, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)

	broken.Store(true)
	cache := newTestCache(t, &testMetrics{})
	err = cache.Sync(ctx, []*Image{debianImg, ubuntuImg}, false)
	require.Error(t, err)

	_, err = cache.store.Resolve(ctx, "registry.test/os/ubuntu:24.04")
	require.NoError(t, err, "other images must still be synced")
	_, err = cache.store.Resolve(ctx, "registry.test/os/debian:13")
	require.ErrorIs(t, err, errdef.ErrNotFound)
}

func TestCacheSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, layer := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")

	cache := newTestCache(t, &testMetrics{})
	img, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))

	reopened, err := NewCache(cache.log, cache.Root(), testRetryPolicy, nil)
	require.NoError(t, err)
	require.True(t, reopened.isOSLayer(layer.Digest))
	desc, err := reopened.store.Resolve(ctx, "registry.test/os/ubuntu:24.04")
	require.NoError(t, err)
	require.Equal(t, manifest.Digest, desc.Digest)
}

func TestServerIsReadOnly(t *testing.T) {
	ctx := context.Background()
	origin := newTestOrigin(t, nil)
	repo := origin.repo("os/ubuntu")
	manifest, layer := pushOSImage(t, repo, "ubuntu 24.04")
	tag(t, repo, manifest, "24.04")
	otherRepo := origin.repo("os/debian")
	other, otherLayer := pushOSImage(t, otherRepo, "debian 13")
	tag(t, otherRepo, other, "13")

	metrics := &testMetrics{}
	cache := newTestCache(t, metrics)
	url, _ := newTestServer(t, cache, metrics)

	ubuntuImg, err := origin.resolver().Resolve(ctx, ubuntu)
	require.NoError(t, err)
	debianImg, err := origin.resolver().Resolve(ctx, "oci://"+originHost+"/os/debian:13")
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{ubuntuImg, debianImg}, false))

	const repoPath = "/v2/registry.test/os/ubuntu"
	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/v2/", http.StatusOK},
		{http.MethodHead, repoPath + "/manifests/24.04", http.StatusOK},
		{http.MethodGet, repoPath + "/blobs/" + layer.Digest.String(), http.StatusOK},
		{http.MethodPut, repoPath + "/manifests/24.04", http.StatusMethodNotAllowed},
		{http.MethodPost, repoPath + "/blobs/uploads/", http.StatusMethodNotAllowed},
		{http.MethodDelete, repoPath + "/manifests/24.04", http.StatusMethodNotAllowed},
		{http.MethodPatch, repoPath + "/blobs/uploads/123", http.StatusMethodNotAllowed},
		{http.MethodGet, "/v2/_catalog", http.StatusNotFound},
		{http.MethodGet, repoPath + "/tags/list", http.StatusNotFound},
		{http.MethodGet, repoPath + "/referrers/" + manifest.Digest.String(), http.StatusNotFound},
		{http.MethodGet, repoPath + "/blobs/not-a-digest", http.StatusBadRequest},
		{http.MethodGet, repoPath + "/blobs/sha256:../../../../etc/passwd", http.StatusBadRequest},
		{http.MethodGet, "/v2/Registry.Test/OS/manifests/24.04", http.StatusBadRequest},
		{http.MethodGet, "/v2/registry.test/os/unknown/manifests/24.04", http.StatusNotFound},
		// blobs are only served for artifacts of the requested repository
		{http.MethodGet, repoPath + "/blobs/" + otherLayer.Digest.String(), http.StatusNotFound},
		{http.MethodGet, "/", http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			req, err := http.NewRequest(tt.method, url+tt.path, nil)
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			require.Equal(t, tt.want, resp.StatusCode)
		})
	}

	// HEAD must not count as download of the os image
	require.Equal(t, 1, metrics.downloads)

	// the cache must not be changed by any request
	count, err := cache.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, count)
	_, err = os.Stat(cache.blobPath(layer.Digest))
	require.NoError(t, err)
}
