package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/spf13/afero"
)

type CacheEntities []CacheEntity

type CacheEntity interface {
	GetName() string
	GetSubPath() string
	GetSize() int64
	HasMD5() bool
	DownloadMD5(ctx context.Context, target *afero.File, c *http.Client, s3downloader *transfermanager.Client) (string, error)
	Download(ctx context.Context, target afero.File, c *http.Client, s3downloader *transfermanager.Client) (int64, error)
}

type LocalFile struct {
	Name    string
	SubPath string
	Size    int64
}

func (l LocalFile) GetName() string {
	return l.Name
}

func (l LocalFile) GetSubPath() string {
	return l.SubPath
}

func (l LocalFile) GetSize() int64 {
	return l.Size
}

func (l LocalFile) HasMD5() bool {
	return false
}

func (l LocalFile) DownloadMD5(ctx context.Context, target *afero.File, c *http.Client, s3downloader *transfermanager.Client) (string, error) {
	return "", nil
}

func (l LocalFile) Download(ctx context.Context, target afero.File, c *http.Client, s3downloader *transfermanager.Client) (int64, error) {
	return 0, fmt.Errorf("not implemented on local file")
}

func semverOrURL(url string) string {
	// try to find a semver version somewhere in the path...
	for p := range strings.SplitSeq(url, "/") {
		version, err := semver.NewVersion(strings.TrimPrefix(p, "v"))
		if err == nil {
			return version.String()
		}
	}
	return url
}
