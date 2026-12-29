package sync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"sync"
	"testing"

	"github.com/Masterminds/semver/v3"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/metal-stack/metal-image-cache-sync/pkg/api"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"
)

const (
	cacheRoot = "/tmp/test-path"
)

func Test_currentFileIndex(t *testing.T) {
	tests := []struct {
		name      string
		fsModFunc func(t *testing.T, fs afero.Fs)
		want      api.CacheEntities
		wantErr   bool
	}{
		{
			name:      "no files, empty index",
			fsModFunc: nil,
			want:      nil,
			wantErr:   false,
		},
		{
			name: "lists cached images",
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestFile(t, fs, cacheRoot+"/ubuntu/19.4/20201025/img.tar.lz4")
				createTestFile(t, fs, cacheRoot+"/ubuntu/19.4/20201026/img.tar.lz4")
				createTestFile(t, fs, cacheRoot+"/ubuntu/19.4/20201025/img.tar.lz4.md5")
				createTestFile(t, fs, cacheRoot+"/ubuntu/19.4/20201026/img.tar.lz4.md5")
				createTestFile(t, fs, cacheRoot+"/ubuntu/20.10/20201026/img.tar.lz4")
				createTestFile(t, fs, cacheRoot+"/ubuntu/20.10/20201026/img.tar.lz4.md5")
			},
			want: api.CacheEntities{
				api.LocalFile{
					Name:    "img.tar.lz4",
					SubPath: "ubuntu/19.4/20201025/img.tar.lz4",
					Size:    4,
				},
				api.LocalFile{
					Name:    "img.tar.lz4",
					SubPath: "ubuntu/19.4/20201026/img.tar.lz4",
					Size:    4,
				},
				api.LocalFile{
					Name:    "img.tar.lz4",
					SubPath: "ubuntu/20.10/20201026/img.tar.lz4",
					Size:    4,
				},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			require.NoError(t, fs.MkdirAll(cacheRoot, 0755))
			if tt.fsModFunc != nil {
				tt.fsModFunc(t, fs)
			}
			got, err := currentFileIndex(fs, cacheRoot)
			if (err != nil) != tt.wantErr {
				t.Errorf("Syncer.currentImageIndex() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if diff := cmp.Diff(got, tt.want, cmpopts.IgnoreUnexported()); diff != "" {
				t.Errorf("Syncer.currentImageIndex() diff = %v", diff)
			}
		})
	}
}

func createTestFile(t *testing.T, fs afero.Fs, p string) {
	createTestDir(t, fs, path.Base(p))
	f, err := fs.Create(p)
	require.NoError(t, err)
	defer func() {
		_ = f.Close()
	}()
	_, err = f.WriteString("Test")
	require.NoError(t, err)
}

func createTestDir(t *testing.T, fs afero.Fs, p string) {
	require.NoError(t, fs.MkdirAll(p, 0755))
}

type rangeServingClient struct {
	mu     sync.Mutex
	data   []byte
	ranges []string
}

func (c *rangeServingClient) Do(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	rng := r.Header.Get("Range")
	c.ranges = append(c.ranges, rng)

	m := regexp.MustCompile(`bytes=(\d+)-(\d+)`).FindStringSubmatch(rng)
	if m == nil {
		return nil, fmt.Errorf("unexpected range header %q", rng)
	}
	start, _ := strconv.ParseInt(m[1], 10, 64)
	fin, _ := strconv.ParseInt(m[2], 10, 64)
	fin++

	if fin > int64(len(c.data)) {
		fin = int64(len(c.data))
	}

	bodyBytes := c.data[start:fin]
	resp := &http.Response{
		StatusCode:    http.StatusPartialContent,
		Body:          io.NopCloser(bytes.NewReader(bodyBytes)),
		Header:        http.Header{},
		ContentLength: int64(len(bodyBytes)),
		Request:       r,
	}
	resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, fin-1, len(c.data)))
	resp.Header.Set("Content-Length", fmt.Sprintf("%d", len(bodyBytes)))

	return resp, nil
}

func dlLoggingSvc(data []byte) *transfermanager.Client {
	s3Client := s3.New(s3.Options{
		BaseEndpoint: aws.String("http://localhost"),
		Region:       "dummy",
		Credentials:  aws.AnonymousCredentials{},
		HTTPClient:   &rangeServingClient{data: data},
		UsePathStyle: true,
	})

	return transfermanager.New(s3Client, func(o *transfermanager.Options) {
		o.GetObjectType = tmtypes.GetObjectRanges
	})
}

func TestSyncer_defineImageDiff(t *testing.T) {
	tests := []struct {
		name               string
		fsModFunc          func(t *testing.T, fs afero.Fs)
		currentImages      api.CacheEntities
		remoteChecksumFile string
		wantImages         api.CacheEntities
		remove             api.CacheEntities
		keep               api.CacheEntities
		add                api.CacheEntities
		wantErr            bool
	}{
		{
			name:          "no current, no want images -> nothing to do",
			currentImages: nil,
			wantImages:    nil,
			add:           nil,
			keep:          nil,
			remove:        nil,
			wantErr:       false,
		},
		{
			name: "remove unexisting images",
			currentImages: api.CacheEntities{
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201026/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
			},
			wantImages: nil,
			add:        nil,
			remove: api.CacheEntities{
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201026/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
			},
			wantErr: false,
		},
		{
			name:          "add new images",
			currentImages: nil,
			wantImages: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
				},
				&api.OS{
					Name:       "debian",
					Version:    semver.MustParse("20.4"),
					BucketKey:  "metal-os/master/ubuntu/20.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
				},
			},
			add: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
				},
				&api.OS{
					Name:       "debian",
					Version:    semver.MustParse("20.4"),
					BucketKey:  "metal-os/master/ubuntu/20.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
				},
			},
			remove:  nil,
			wantErr: false,
		},
		{
			name: "don't download existing images when checksum is proper",
			currentImages: api.CacheEntities{
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
			},
			wantImages: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4.20201025"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					MD5Ref: s3types.Object{
						Key: new("metal-os/master/ubuntu/19.4/20201025/img.tar.lz4.md5"),
					},
				},
			},
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestFile(t, fs, cacheRoot+"/metal-os/master/ubuntu/19.4/20201025/img.tar.lz4")
			},
			add: nil,
			keep: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4.20201025"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					MD5Ref: s3types.Object{
						Key: new("metal-os/master/ubuntu/19.4/20201025/img.tar.lz4.md5"),
					},
				},
			},
			remove:  nil,
			wantErr: false,
		},
		{
			name: "download existing images when checksum is incorrect",
			currentImages: api.CacheEntities{
				&api.OS{
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					Version:    &semver.Version{},
				},
			},
			wantImages: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4.20201025"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					MD5Ref: s3types.Object{
						Key: new("metal-os/master/ubuntu/19.4/20201025/img.tar.lz4.md5"),
					},
				},
			},
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestFile(t, fs, cacheRoot+"/metal-os/master/ubuntu/19.4/20201025/img.tar.lz4")
			},
			remoteChecksumFile: "not-equal",
			add: api.CacheEntities{
				&api.OS{
					Name:       "ubuntu",
					Version:    semver.MustParse("19.4.20201025"),
					BucketKey:  "metal-os/master/ubuntu/19.4/20201025/img.tar.lz4",
					BucketName: "metal-os",
					MD5Ref: s3types.Object{
						Key: new("metal-os/master/ubuntu/19.4/20201025/img.tar.lz4.md5"),
					},
				},
			},
			remove:  nil,
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			require.NoError(t, fs.MkdirAll(cacheRoot, 0755))
			if tt.fsModFunc != nil {
				tt.fsModFunc(t, fs)
			}

			remoteChecksumFile := "0cbc6611f5540bd0809a388dc95a615b  img.tar.lz4"
			if tt.remoteChecksumFile != "" {
				remoteChecksumFile = tt.remoteChecksumFile
			}

			d := dlLoggingSvc([]byte(remoteChecksumFile))
			s := &Syncer{
				logger: slog.Default(),
				fs:     fs,
				s3:     d,
				stop:   context.TODO(),
			}

			gotRemove, gotKeep, gotAdd, err := s.defineDiff(cacheRoot, tt.currentImages, tt.wantImages)
			if (err != nil) != tt.wantErr {
				t.Errorf("Syncer.defineImageDiff() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if diff := cmp.Diff(gotAdd, tt.add, protocmp.Transform(), cmpopts.IgnoreUnexported(s3types.Object{})); diff != "" {
				t.Errorf("Syncer.defineImageDiff() add diff = %v", diff)
			}
			if diff := cmp.Diff(gotKeep, tt.keep, protocmp.Transform(), cmpopts.IgnoreUnexported(s3types.Object{})); diff != "" {
				t.Errorf("Syncer.defineImageDiff() keep diff = %v", diff)
			}
			if diff := cmp.Diff(gotRemove, tt.remove, protocmp.Transform(), cmpopts.IgnoreUnexported(s3types.Object{})); diff != "" {
				t.Errorf("Syncer.defineImageDiff() remove diff = %v", diff)
			}
		})
	}
}

func Test_cleanEmptyDirs(t *testing.T) {
	tests := []struct {
		name        string
		fsModFunc   func(t *testing.T, fs afero.Fs)
		fsCheckFunc func(t *testing.T, fs afero.Fs)
		wantErr     error
	}{
		{
			name:      "no directory contents, nothing happens",
			fsModFunc: nil,
			wantErr:   nil,
		},
		{
			name: "flat deletion",
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestDir(t, fs, cacheRoot+"/ubuntu")
			},
			fsCheckFunc: func(t *testing.T, fs afero.Fs) {
				exists, err := afero.Exists(fs, cacheRoot+"/ubuntu")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")
			},
			wantErr: nil,
		},
		{
			name: "recursive deletion 1",
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestDir(t, fs, cacheRoot+"/ubuntu/20.10/20201027")
			},
			fsCheckFunc: func(t *testing.T, fs afero.Fs) {
				exists, err := afero.Exists(fs, cacheRoot+"/ubuntu/20.10/20201027")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")

				exists, err = afero.Exists(fs, cacheRoot+"/ubuntu/20.10")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")

				exists, err = afero.Exists(fs, cacheRoot+"/ubuntu")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")
			},
			wantErr: nil,
		},
		{
			name: "recursive deletion 2",
			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestFile(t, fs, cacheRoot+"/ubuntu/20.4/20201028/img.tar.lz4")
				createTestDir(t, fs, cacheRoot+"/ubuntu/20.10/20201027")
			},
			fsCheckFunc: func(t *testing.T, fs afero.Fs) {
				exists, err := afero.Exists(fs, cacheRoot+"/ubuntu/20.10/20201027")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")

				exists, err = afero.Exists(fs, cacheRoot+"/ubuntu/20.10")
				require.NoError(t, err)
				assert.False(t, exists, "dir still exists")

				exists, err = afero.Exists(fs, cacheRoot+"/ubuntu")
				require.NoError(t, err)
				assert.True(t, exists, "dir was deleted")
			},
			wantErr: nil,
		},
		{
			name: "kind of realistic scenario",

			fsModFunc: func(t *testing.T, fs afero.Fs) {
				createTestDir(t, fs, cacheRoot+"/boot/metal-hammer/releases/download/v0.8.0")
				createTestFile(t, fs, cacheRoot+"/boot/metal-hammer/pull-requests/pr-title/metal-hammer-initrd.img.lz4")
				createTestFile(t, fs, cacheRoot+"/boot/metal-hammer/pull-requests/pr-title/metal-hammer-initrd.img.lz4.md5")
				createTestFile(t, fs, cacheRoot+"/ubuntu/20.10/20201026/img.tar.lz4")
				createTestFile(t, fs, cacheRoot+"/ubuntu/20.10/20201026/img.tar.lz4.md5")
				createTestDir(t, fs, cacheRoot+"/firewall/2.0/20210131")
				createTestDir(t, fs, cacheRoot+"/firewall/2.0/20210207")
				createTestFile(t, fs, cacheRoot+"/firewall/2.0/20210304/img.tar.lz4")
				createTestFile(t, fs, cacheRoot+"/firewall/2.0/20210304/img.tar.lz4.md5")
			},
			fsCheckFunc: func(t *testing.T, fs afero.Fs) {
				for _, subPath := range []string{
					"/boot/metal-hammer/releases",
					"/firewall/2.0.20210131",
					"/firewall/2.0.20210207",
				} {
					exists, err := afero.Exists(fs, cacheRoot+subPath)
					require.NoError(t, err)
					assert.False(t, exists, "dir still exists")
				}

				for _, subPath := range []string{
					"/boot/metal-hammer/pull-requests/pr-title/metal-hammer-initrd.img.lz4",
					"/boot/metal-hammer/pull-requests/pr-title/metal-hammer-initrd.img.lz4.md5",
					"/ubuntu/20.10/20201026/img.tar.lz4",
					"/ubuntu/20.10/20201026/img.tar.lz4.md5",
					"/firewall/2.0/20210304/img.tar.lz4",
					"/firewall/2.0/20210304/img.tar.lz4.md5",
				} {
					exists, err := afero.Exists(fs, cacheRoot+subPath)
					require.NoError(t, err)
					assert.True(t, exists, "dir was deleted")
				}
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			require.NoError(t, fs.MkdirAll(cacheRoot, 0755))
			if tt.fsModFunc != nil {
				tt.fsModFunc(t, fs)
			}

			err := cleanEmptyDirs(fs, cacheRoot)
			if diff := cmp.Diff(err, tt.wantErr); diff != "" {
				t.Errorf("cleanEmptyDirs() diff = %v", diff)
			}

			if tt.fsCheckFunc != nil {
				tt.fsCheckFunc(t, fs)
			}
		})
	}
}
