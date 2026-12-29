package oci

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"testing"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote"
)

// TestEndToEnd syncs an os image artifact, pushed like metal-images does, from a real registry
// and pulls it from the cache like metal-hammer does.
func TestEndToEnd(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctx := context.Background()

	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "registry:3",
			ExposedPorts: []string{"5000/tcp"},
			WaitingFor: wait.ForAll(
				wait.ForLog("listening on"),
				wait.ForListeningPort("5000/tcp"),
			),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, c)
	require.NoError(t, err)

	host, err := c.Host(ctx)
	require.NoError(t, err)
	port, err := c.MappedPort(ctx, "5000")
	require.NoError(t, err)

	// the origin must be reachable without port to be mirrored, see newTestOrigin
	origin := &testOrigin{t: t, client: dialingClient(fmt.Sprintf("%s:%d", host, port.Num()))}

	// a layer big enough to be transferred in chunks
	osImage := make([]byte, 8*1024*1024)
	_, err = rand.Read(osImage)
	require.NoError(t, err)

	repo := origin.repo("metal-stack/os/ubuntu")
	manifest, layer := pushOSImage(t, repo, string(osImage))
	tag(t, repo, manifest, "24.04-stable")

	metrics := &testMetrics{}
	cache, err := NewCache(slog.Default(), t.TempDir(), testRetryPolicy, metrics)
	require.NoError(t, err)

	img, err := origin.resolver().Resolve(ctx, "oci://"+originHost+"/metal-stack/os/ubuntu:24.04-stable")
	require.NoError(t, err)
	require.NoError(t, cache.Sync(ctx, []*Image{img}, false))

	_, mirror := newTestServer(t, cache, metrics)
	mirrored := mirror(originHost + "/metal-stack/os/ubuntu")

	// same steps as metal-hammer: resolve the tag, fetch the manifest, stream the os image layer
	desc, err := mirrored.Resolve(ctx, "24.04-stable")
	require.NoError(t, err)
	require.Equal(t, manifest.Digest, desc.Digest)

	raw, err := content.FetchAll(ctx, mirrored, desc)
	require.NoError(t, err)
	got, err := content.ReadAll(mustFetch(t, mirrored, layer), layer)
	require.NoError(t, err)
	require.Equal(t, osImage, got)
	require.Contains(t, string(raw), OSImageLayerMediaType)

	require.Equal(t, 1, metrics.syncDownloads)
	require.Equal(t, 1, metrics.downloads)
	require.Equal(t, ocispec.MediaTypeImageManifest, desc.MediaType)
}

func mustFetch(t *testing.T, repo *remote.Repository, desc ocispec.Descriptor) io.Reader {
	t.Helper()
	rc, err := repo.Fetch(context.Background(), desc)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rc.Close() })
	return rc
}
