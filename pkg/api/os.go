package api

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	apiv2 "github.com/metal-stack/api/go/metalstack/api/v2"
	"github.com/metal-stack/metal-image-cache-sync/pkg/oci"
	"github.com/spf13/afero"
)

type OS struct {
	Name       string
	Version    *semver.Version
	ApiRef     *apiv2.Image
	ImageRef   s3types.Object
	MD5Ref     s3types.Object
	BucketKey  string
	BucketName string
	// OCI is set if the image is an OCI artifact, the s3 related fields are empty in this case.
	OCI *oci.Image
}
type OSImagesByVersion map[string][]OS
type OSImagesByOS map[string]OSImagesByVersion

func SortOSImagesByName(imgs []*OS) {
	sort.Slice(imgs, func(i, j int) bool {
		if imgs[i].Name == imgs[j].Name {
			return imgs[i].Version.LessThan(imgs[j].Version)
		}
		return strings.Compare(imgs[i].Name, imgs[j].Name) < 0
	})
}

func (o *OS) MajorMinor() (string, error) {
	if o.Version == nil {
		return "", fmt.Errorf("image version is nil")
	}
	return fmt.Sprintf("%d.%d", o.Version.Major(), o.Version.Minor()), nil
}

func (o *OS) GetName() string {
	return o.ApiRef.Id
}

func (o *OS) GetSubPath() string {
	if o.OCI != nil {
		return o.OCI.Reference.StoreReference
	}
	return o.BucketKey
}

func (o *OS) GetSize() int64 {
	if o.OCI != nil {
		return o.OCI.Size()
	}
	if o.ImageRef.Size == nil {
		return 0
	}
	return *o.ImageRef.Size
}

// sizeParts returns the size of the parts of the image stored in the cache, keyed by an unique identifier.
// OCI artifacts may share blobs.
func (o *OS) sizeParts() map[string]int64 {
	if o.OCI != nil {
		parts := make(map[string]int64, len(o.OCI.Blobs))
		for d, size := range o.OCI.Blobs {
			parts["oci:"+d.String()] = size
		}
		return parts
	}
	return map[string]int64{"s3:" + o.BucketKey: o.GetSize()}
}

// TotalSize returns the size the given images occupy in the cache, blobs shared by OCI artifacts are counted once.
func TotalSize(imgs []*OS) int64 {
	parts := map[string]int64{}
	for _, img := range imgs {
		maps.Copy(parts, img.sizeParts())
	}
	var size int64
	for _, s := range parts {
		size += s
	}
	return size
}

func (o *OS) HasMD5() bool {
	return true
}

func (o *OS) DownloadMD5(ctx context.Context, target *afero.File, c *http.Client, s3downloader *transfermanager.Client) (string, error) {
	if target != nil {
		_, err := s3downloader.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
			Bucket:   &o.BucketName,
			Key:      o.MD5Ref.Key,
			WriterAt: *target,
		})
		if err != nil {
			return "", fmt.Errorf("error downloading checksum of image: %s error:%w", o.BucketKey, err)
		}
		return "", nil
	}

	buff := tmtypes.NewWriteAtBuffer(nil)
	_, err := s3downloader.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
		Bucket:   &o.BucketName,
		Key:      o.MD5Ref.Key,
		WriterAt: buff,
	})
	if err != nil {
		return "", fmt.Errorf("error downloading checksum of image: %s error:%w", o.BucketKey, err)
	}

	parts := strings.Fields(string(buff.Bytes()))
	if len(parts) == 0 {
		return "", fmt.Errorf("md5 sum file has unexpected format")
	}

	return parts[0], nil
}

func (o *OS) Download(ctx context.Context, target afero.File, c *http.Client, s3downloader *transfermanager.Client) (int64, error) {
	out, err := s3downloader.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
		Bucket:   &o.BucketName,
		Key:      &o.BucketKey,
		WriterAt: target,
	})
	if err != nil {
		return 0, fmt.Errorf("image download error:%w", err)
	}

	return aws.ToInt64(out.ContentLength), nil
}
