package synclister

import (
	"fmt"
	"log/slog"
	"testing"

	"github.com/Masterminds/semver/v3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	apiv2 "github.com/metal-stack/api/go/metalstack/api/v2"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/metal-stack/metal-image-cache-sync/pkg/api"
	"github.com/metal-stack/metal-image-cache-sync/pkg/oci"
)

func tarball(name, version string, size int64) api.OS {
	return api.OS{
		Name:      name,
		Version:   semver.MustParse(version),
		ApiRef:    &apiv2.Image{Id: name + "-" + version},
		BucketKey: fmt.Sprintf("metal-os/%s/%s/img.tar.lz4", name, version),
		ImageRef:  s3types.Object{Size: &size},
	}
}

func ociImage(name, version string, blobs map[string]int64) api.OS {
	img := &oci.Image{
		Reference: &oci.Reference{StoreReference: "registry.test/os/" + name + ":" + version},
		Blobs:     map[digest.Digest]int64{},
	}
	for content, size := range blobs {
		img.Blobs[digest.FromString(content)] = size
	}
	return api.OS{
		Name:    name,
		Version: semver.MustParse(version),
		ApiRef:  &apiv2.Image{Id: name + "-" + version},
		OCI:     img,
	}
}

func byVariant(imgs ...api.OS) api.OSImagesByOS {
	result := api.OSImagesByOS{}
	for _, img := range imgs {
		versions, ok := result[img.Name]
		if !ok {
			versions = api.OSImagesByVersion{}
			result[img.Name] = versions
		}
		mm, _ := img.MajorMinor()
		versions[mm] = append(versions[mm], img)
	}
	return result
}

func ids(imgs []*api.OS) []string {
	var result []string
	for _, img := range imgs {
		result = append(result, img.GetName())
	}
	return result
}

func TestSelectImages(t *testing.T) {
	tests := []struct {
		name   string
		config api.Config
		images api.OSImagesByOS
		want   []string
	}{
		{
			name:   "all images are kept below the maximum cache size",
			config: api.Config{MaxCacheSize: 1000, MinImagesPerName: 1, MaxImagesPerName: -1},
			images: byVariant(
				tarball("ubuntu", "24.4.1", 100),
				tarball("ubuntu", "24.4.2", 100),
				tarball("ubuntu", "24.4.3", 100),
			),
			want: []string{"ubuntu-24.4.1", "ubuntu-24.4.2", "ubuntu-24.4.3"},
		},
		{
			name:   "oldest images are removed above the maximum cache size",
			config: api.Config{MaxCacheSize: 250, MinImagesPerName: 1, MaxImagesPerName: -1},
			images: byVariant(
				tarball("ubuntu", "24.4.1", 100),
				tarball("ubuntu", "24.4.2", 100),
				tarball("ubuntu", "24.4.3", 100),
			),
			want: []string{"ubuntu-24.4.2", "ubuntu-24.4.3"},
		},
		{
			name:   "minimum images per name exceed the maximum cache size",
			config: api.Config{MaxCacheSize: 100, MinImagesPerName: 2, MaxImagesPerName: -1},
			images: byVariant(
				tarball("ubuntu", "24.4.1", 100),
				tarball("ubuntu", "24.4.2", 100),
				tarball("ubuntu", "24.4.3", 100),
			),
			want: []string{"ubuntu-24.4.2", "ubuntu-24.4.3"},
		},
		{
			name:   "maximum images per name",
			config: api.Config{MaxCacheSize: 1000, MinImagesPerName: 1, MaxImagesPerName: 2},
			images: byVariant(
				tarball("ubuntu", "24.4.1", 100),
				tarball("ubuntu", "24.4.2", 100),
				tarball("ubuntu", "24.4.3", 100),
			),
			want: []string{"ubuntu-24.4.2", "ubuntu-24.4.3"},
		},
		{
			name:   "tarballs and oci images share the cache size",
			config: api.Config{MaxCacheSize: 200, MinImagesPerName: 1, MaxImagesPerName: -1},
			images: byVariant(
				tarball("ubuntu", "24.4.1", 100),
				ociImage("ubuntu", "24.4.2", map[string]int64{"manifest-2": 1, "layer-2": 99}),
				ociImage("ubuntu", "24.4.3", map[string]int64{"manifest-3": 1, "layer-3": 99}),
				tarball("debian", "13.0.1", 50),
			),
			want: []string{"debian-13.0.1", "ubuntu-24.4.3"},
		},
		{
			name:   "blobs shared by oci images are counted once",
			config: api.Config{MaxCacheSize: 120, MinImagesPerName: 1, MaxImagesPerName: -1},
			images: byVariant(
				ociImage("ubuntu", "24.4.1", map[string]int64{"manifest-1": 10, "layer": 100}),
				ociImage("ubuntu", "24.4.2", map[string]int64{"manifest-2": 10, "layer": 100}),
			),
			want: []string{"ubuntu-24.4.1", "ubuntu-24.4.2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &SyncLister{logger: slog.Default(), config: &tt.config}
			require.Equal(t, tt.want, ids(s.selectImages(tt.images)))
		})
	}
}
