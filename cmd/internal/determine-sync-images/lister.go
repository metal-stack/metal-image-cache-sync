package synclister

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	apiclient "github.com/metal-stack/api/go/client"
	apiv2 "github.com/metal-stack/api/go/metalstack/api/v2"

	"github.com/metal-stack/metal-image-cache-sync/cmd/internal/metrics"
	"github.com/metal-stack/metal-image-cache-sync/pkg/api"
	"github.com/metal-stack/metal-image-cache-sync/pkg/oci"
	"github.com/metal-stack/metal-image-cache-sync/pkg/utils"
)

type SyncLister struct {
	logger         *slog.Logger
	client         apiclient.Client
	config         *api.Config
	s3             *s3.Client
	stop           context.Context
	imageCollector *metrics.ImageCollector
	httpClient     *http.Client
	// ociResolver resolves images which are OCI artifacts, nil if the oci cache is disabled.
	ociResolver *oci.Resolver
}

func NewSyncLister(logger *slog.Logger, client apiclient.Client, s3 *s3.Client, ociResolver *oci.Resolver, imageCollector *metrics.ImageCollector, config *api.Config, stop context.Context) *SyncLister {
	return &SyncLister{
		logger:         logger,
		client:         client,
		config:         config,
		s3:             s3,
		stop:           stop,
		imageCollector: imageCollector,
		httpClient:     http.DefaultClient,
		ociResolver:    ociResolver,
	}
}

func (s *SyncLister) DetermineImageSyncList(ctx context.Context) ([]*api.OS, error) {
	s3Images, err := s.retrieveImagesFromS3()
	if err != nil {
		return nil, fmt.Errorf("error listing images in s3:%w", err)
	}

	resp, err := s.client.Apiv2().Image().List(ctx, &apiv2.ImageServiceListRequest{})
	if err != nil {
		return nil, fmt.Errorf("error listing images:%w", err)
	}

	s.imageCollector.SetMetalAPIImageCount(len(resp.Images))

	expirationGraceDays := 24 * time.Hour * time.Duration(s.config.ExpirationGraceDays) // nolint:gosec

	images := api.OSImagesByOS{}
	for _, img := range resp.Images {
		if s.isExcluded(img.Url) {
			s.logger.Debug("skipping image with exclude URL", "id", img.Id, "url", img.Url)
			continue
		}

		if img.ExpiresAt != nil {
			if time.Since(img.ExpiresAt.AsTime()) > expirationGraceDays {
				s.logger.Debug("not considering expired image, skipping", "id", img.Id)
				continue
			}
		}

		os, ver, err := utils.GetOsAndSemver(img.Id)
		if err != nil {
			s.logger.Error("could not extract os and version, skipping", "image", img.Id, "error", err)
			continue
		}

		versions, ok := images[os]
		if !ok {
			versions = api.OSImagesByVersion{}
		}

		majorMinor := fmt.Sprintf("%d.%d", ver.Major(), ver.Minor())
		imageVersions := versions[majorMinor]

		if oci.IsOCI(img.Url) {
			if s.ociResolver == nil {
				s.logger.Debug("oci cache is disabled, skipping oci image", "id", img.Id, "url", img.Url)
				continue
			}

			ociImage, err := s.ociResolver.Resolve(ctx, img.Url)
			if err != nil {
				s.logger.Error("oci image is not accessible, skipping", "id", img.Id, "url", img.Url, "error", err)
				continue
			}

			versions[majorMinor] = append(imageVersions, api.OS{
				Name:    os,
				Version: ver,
				ApiRef:  img,
				OCI:     ociImage,
			})
			images[os] = versions
			continue
		}

		u, err := url.Parse(img.Url)
		if err != nil {
			s.logger.Error("image url is invalid, skipping", "error", err)
			continue
		}

		bucketKey := u.Path[1:]

		s3Image, ok := s3Images[bucketKey]
		if !ok {
			s.logger.Error("image is not contained in global image store, skipping", "path", u.Path, "id", img.Id)
			continue
		}

		s3MD5, ok := s3Images[bucketKey+".md5"]
		if !ok {
			s.logger.Error("image md5 is not contained in global image store, skipping", "path", u.Path, "id", img.Id)
			continue
		}

		imageVersions = append(imageVersions, api.OS{
			Name:       os,
			Version:    ver,
			ApiRef:     img,
			BucketKey:  bucketKey,
			BucketName: s.config.ImageBucket,
			ImageRef:   s3Image,
			MD5Ref:     s3MD5,
		})

		versions[majorMinor] = imageVersions
		images[os] = versions
	}

	syncImages := s.selectImages(images)

	s.imageCollector.SetUnsyncedImageCount(len(resp.Images) - len(syncImages))

	return syncImages, nil
}

// selectImages selects the images to sync: at most max images per name, reduced to the maximum cache size
// as long as there are more than min images per name.
func (s *SyncLister) selectImages(images api.OSImagesByOS) []*api.OS {
	var syncImages []*api.OS
	for _, versions := range images {
		for _, versionedImages := range versions {
			sort.Slice(versionedImages, func(i, j int) bool {
				return versionedImages[i].Version.GreaterThan(versionedImages[j].Version)
			})
			amount := 0
			for _, img := range versionedImages {
				if s.config.MaxImagesPerName > 0 && amount >= s.config.MaxImagesPerName {
					break
				}
				amount += 1
				syncImages = append(syncImages, &img)
			}
		}
	}

	api.SortOSImagesByName(syncImages)

	for api.TotalSize(syncImages) > s.config.MaxCacheSize {
		var err error
		syncImages, err = s.reduce(syncImages)
		if err != nil {
			s.logger.Warn("cannot reduce anymore images (all at minimum size), exceeding maximum cache size")
			break
		}
	}

	return syncImages
}

func (s *SyncLister) isExcluded(url string) bool {
	s.logger.Debug("checking excludes", "excludes", s.config.ExcludePaths, "url", url)

	for _, exclude := range s.config.ExcludePaths {
		if strings.Contains(url, exclude) {
			return true
		}
	}

	return false
}

func (s *SyncLister) DetermineKernelSyncList(ctx context.Context) ([]api.Kernel, error) {
	resp, err := s.client.Apiv2().Partition().List(ctx, &apiv2.PartitionServiceListRequest{})
	if err != nil {
		return nil, fmt.Errorf("error listing partitions:%w", err)
	}

	var result []api.Kernel
	urls := map[string]bool{}

	for _, p := range resp.Partitions {
		if p.BootConfiguration == nil {
			continue
		}

		kernelURL := p.BootConfiguration.KernelUrl

		if urls[kernelURL] {
			continue
		}

		if s.isExcluded(kernelURL) {
			s.logger.Debug("skipping kernel with exclude URL", "url", kernelURL)
			continue
		}

		u, err := url.Parse(kernelURL)
		if err != nil {
			s.logger.Error("kernel url is invalid, skipping", "error", err)
			continue
		}

		size, err := retrieveContentLength(s.stop, s.httpClient, u.String())
		if err != nil {
			s.logger.Warn("unable to determine kernel download size", "error", err)
		}

		result = append(result, api.Kernel{
			SubPath: strings.TrimPrefix(u.Path, "/"),
			URL:     kernelURL,
			Size:    size,
		})
		urls[kernelURL] = true
	}

	return result, nil
}

func (s *SyncLister) DetermineBootImageSyncList(ctx context.Context) ([]api.BootImage, error) {
	resp, err := s.client.Apiv2().Partition().List(ctx, &apiv2.PartitionServiceListRequest{})
	if err != nil {
		return nil, fmt.Errorf("error listing partitions:%w", err)
	}

	var result []api.BootImage
	urls := map[string]bool{}

	for _, p := range resp.Partitions {
		if p.BootConfiguration == nil {
			continue
		}

		bootImageURL := p.BootConfiguration.ImageUrl

		if urls[bootImageURL] {
			continue
		}

		if s.isExcluded(bootImageURL) {
			s.logger.Debug("skipping boot image with exclude URL", "url", bootImageURL)
			continue
		}

		u, err := url.Parse(bootImageURL)
		if err != nil {
			s.logger.Error("boot image url is invalid, skipping", "error", err)
			continue
		}

		size, err := retrieveContentLength(s.stop, s.httpClient, u.String())
		if err != nil {
			s.logger.Warn("unable to determine boot image download size", "error", err)
		}

		md5URL := u.String() + ".md5"
		_, err = retrieveContentLength(s.stop, s.httpClient, md5URL)
		if err != nil {
			s.logger.Error("boot image md5 does not exist, skipping", "url", md5URL, "error", err)
			continue
		}

		result = append(result, api.BootImage{
			SubPath: strings.TrimPrefix(u.Path, "/"),
			URL:     bootImageURL,
			Size:    size,
		})
		urls[bootImageURL] = true
	}

	return result, nil
}

func retrieveContentLength(ctx context.Context, c *http.Client, url string) (int64, error) {
	req, err := http.NewRequest(http.MethodHead, url, nil)
	if err != nil {
		return 0, fmt.Errorf("unable to create head request:%w", err)
	}

	req = req.WithContext(ctx)

	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("head request to url did not return OK: %s", url)
	}

	size, err := strconv.Atoi(resp.Header.Get("Content-Length"))
	if err != nil {
		return 0, fmt.Errorf("content-length header value could not be converted to integer:%w", err)
	}

	return int64(size), nil // nolint:gosec
}

// reduce removes the oldest image of the image variant with the most images,
// if this variant has more than the minimum amount of images.
func (s *SyncLister) reduce(images []*api.OS) ([]*api.OS, error) {
	groups := map[string][]*api.OS{}
	for _, img := range images {
		key := fmt.Sprintf("%s-%d.%d", img.Name, img.Version.Major(), img.Version.Minor())
		groups[key] = append(groups[key], img)
	}

	var biggestGroup string
	currentBiggest := 1
	var groupNames []string
	for g := range groups {
		groupNames = append(groupNames, g)
	}
	sort.Strings(groupNames)
	for _, name := range groupNames {
		amount := len(groups[name])
		if amount > s.config.MinImagesPerName && amount > currentBiggest {
			currentBiggest = amount
			biggestGroup = name
		}
	}

	if biggestGroup == "" {
		return images, fmt.Errorf("can not reduce any further")
	}

	groupImages := groups[biggestGroup]
	groups[biggestGroup] = append([]*api.OS{}, groupImages[1:]...)

	var result []*api.OS
	for _, imgs := range groups {
		result = append(result, imgs...)
	}

	api.SortOSImagesByName(result)

	return result, nil
}

func (s *SyncLister) retrieveImagesFromS3() (map[string]s3types.Object, error) {
	res := map[string]s3types.Object{}

	var marker *string
	for {
		page, err := s.s3.ListObjects(s.stop, &s3.ListObjectsInput{
			Bucket: &s.config.ImageBucket,
			Marker: marker,
		})
		if err != nil {
			return nil, fmt.Errorf("cannot list s3 objects:%w", err)
		}

		for _, o := range page.Contents {
			res[*o.Key] = o
		}

		if !aws.ToBool(page.IsTruncated) || len(page.Contents) == 0 {
			break
		}

		// NextMarker is only returned when a delimiter is set, otherwise the last key is used as marker
		marker = page.NextMarker
		if marker == nil {
			marker = page.Contents[len(page.Contents)-1].Key
		}
	}

	return res, nil
}
