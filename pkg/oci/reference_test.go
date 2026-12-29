package oci

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// These test vectors must be kept in sync with TestMirrorReference in metal-hammer,
// which pulls the artifacts from <mirror>/<Repository>.
func TestParseReference(t *testing.T) {
	const digest = "sha256:b5b2b2c507a0944348e0303114d8d93aaaa081732b86451d9bce1f432a537bc7"

	tests := []struct {
		origin         string
		wantRepository string
		wantStoreRef   string
		wantErr        bool
	}{
		{
			origin:         "oci://ghcr.io/metal-stack/os/ubuntu:24.04",
			wantRepository: "ghcr.io/metal-stack/os/ubuntu",
			wantStoreRef:   "ghcr.io/metal-stack/os/ubuntu:24.04",
		},
		{
			origin:         "ghcr.io/metal-stack/os/debian:13-stable",
			wantRepository: "ghcr.io/metal-stack/os/debian",
			wantStoreRef:   "ghcr.io/metal-stack/os/debian:13-stable",
		},
		{
			origin:         "oci://ghcr.io/metal-stack/os/ubuntu@" + digest,
			wantRepository: "ghcr.io/metal-stack/os/ubuntu",
			wantStoreRef:   "ghcr.io/metal-stack/os/ubuntu@" + digest,
		},
		{
			origin:         "oci://registry.example.com/ubuntu:24.04",
			wantRepository: "registry.example.com/ubuntu",
			wantStoreRef:   "registry.example.com/ubuntu:24.04",
		},
		{
			// a port is not allowed in a repository path
			origin:  "oci://registry.example.com:5000/os/ubuntu:24.04",
			wantErr: true,
		},
		{
			origin:  "oci://ghcr.io/metal-stack/os/ubuntu",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.origin, func(t *testing.T) {
			got, err := ParseReference(tt.origin)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantRepository, got.Repository)
			require.Equal(t, tt.wantStoreRef, got.StoreReference)
		})
	}
}

func TestIsOCI(t *testing.T) {
	require.True(t, IsOCI("oci://ghcr.io/metal-stack/os/ubuntu:24.04"))
	require.False(t, IsOCI("http://images.metal-stack.io/metal-os/ubuntu/24.04/img.tar.lz4"))
}
