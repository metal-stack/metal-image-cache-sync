package oci

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/docker/go-units"
	"github.com/olekukonko/tablewriter"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content/oci"
	"oras.land/oras-go/v2/errdef"
)

// SyncMetrics is notified about artifacts copied into the cache.
type SyncMetrics interface {
	AddOCISyncDownloadBytes(n int64)
	IncrementOCISyncDownloadCount()
}

// Cache stores OCI artifacts in an OCI image layout on disk.
type Cache struct {
	log         *slog.Logger
	root        string
	store       *oci.Store
	retryPolicy RetryPolicy
	metrics     SyncMetrics
	planOutput  io.Writer

	mu       sync.RWMutex
	osLayers map[digest.Digest]bool
}

// NewCache opens or creates the OCI image layout in root.
func NewCache(log *slog.Logger, root string, retryPolicy RetryPolicy, metrics SyncMetrics) (*Cache, error) {
	store, err := oci.New(root)
	if err != nil {
		return nil, fmt.Errorf("unable to open oci store in %s %w", root, err)
	}

	c := &Cache{
		log:         log,
		root:        root,
		store:       store,
		retryPolicy: retryPolicy,
		metrics:     metrics,
		planOutput:  os.Stdout,
		osLayers:    map[digest.Digest]bool{},
	}

	if err := c.refreshOSLayers(context.Background()); err != nil {
		return nil, err
	}

	return c, nil
}

// Root returns the root path of the OCI image layout.
func (c *Cache) Root() string {
	return c.root
}

// Count returns the amount of artifacts in the cache.
func (c *Cache) Count(ctx context.Context) (int, error) {
	tags, err := c.tags(ctx)
	return len(tags), err
}

type syncPlan struct {
	keep     []*Image
	download []*Image
	remove   []string
}

// Sync ensures that exactly the given images are in the cache.
// Images which are no longer wanted are removed first, then missing or changed images are copied from their origin.
// If dry is true, only the sync plan is printed.
func (c *Cache) Sync(ctx context.Context, images []*Image, dry bool) error {
	plan, err := c.plan(ctx, images)
	if err != nil {
		return fmt.Errorf("unable to create oci sync plan %w", err)
	}

	if err := c.printSyncPlan(plan); err != nil {
		return fmt.Errorf("unable to print oci sync plan %w", err)
	}

	if dry {
		c.log.Info("dry run: not downloading or deleting oci images")
		return nil
	}

	// leftovers of interrupted downloads, nothing else writes to the store during a sync
	if err := os.RemoveAll(filepath.Join(c.root, "ingest")); err != nil {
		return fmt.Errorf("unable to clean up oci ingest directory %w", err)
	}

	for _, ref := range plan.remove {
		c.log.Info("removing oci image", "reference", ref)
		if err := c.store.Untag(ctx, ref); err != nil {
			return fmt.Errorf("unable to remove oci image %s %w", ref, err)
		}
	}

	// also cleans up blobs of interrupted downloads and of tags which moved to another digest
	if err := c.store.GC(ctx); err != nil {
		return fmt.Errorf("unable to garbage collect oci store %w", err)
	}

	var errs []error
	for _, img := range plan.download {
		if err := c.download(ctx, img); err != nil {
			c.log.Error("unable to download oci image, retrying in next sync schedule", "image", img.Reference, "error", err)
			errs = append(errs, err)
		}
	}

	if err := c.refreshOSLayers(ctx); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func (c *Cache) plan(ctx context.Context, images []*Image) (*syncPlan, error) {
	plan := &syncPlan{}
	wanted := map[string]bool{}

	for _, img := range images {
		ref := img.Reference.StoreReference
		if wanted[ref] {
			continue
		}
		wanted[ref] = true

		desc, err := c.store.Resolve(ctx, ref)
		switch {
		case errors.Is(err, errdef.ErrNotFound):
			plan.download = append(plan.download, img)
		case err != nil:
			return nil, err
		case desc.Digest != img.Root.Digest:
			c.log.Info("oci image changed in origin, schedule new download", "image", img.Reference, "cached", desc.Digest, "origin", img.Root.Digest)
			plan.download = append(plan.download, img)
		default:
			plan.keep = append(plan.keep, img)
		}
	}

	tags, err := c.tags(ctx)
	if err != nil {
		return nil, err
	}
	for _, tag := range tags {
		if !wanted[tag] {
			plan.remove = append(plan.remove, tag)
		}
	}

	return plan, nil
}

func (c *Cache) download(ctx context.Context, img *Image) error {
	ref := img.Reference.StoreReference
	c.log.Info("downloading oci image", "image", img.Reference, "digest", img.Root.Digest, "size", img.Size(), "to", ref)

	var (
		copied int64
		mu     sync.Mutex
	)
	opts := oras.CopyGraphOptions{
		PostCopy: func(_ context.Context, desc ocispec.Descriptor) error {
			mu.Lock()
			defer mu.Unlock()
			copied += desc.Size
			return nil
		},
	}

	err := withRetry(ctx, c.log, c.retryPolicy, "copy", img.Reference.String(), func() error {
		return oras.CopyGraph(ctx, img.source, c.store, img.Root, opts)
	})
	if err != nil {
		return fmt.Errorf("unable to copy oci image %s %w", img.Reference, err)
	}

	if err := c.store.Tag(ctx, img.Root, ref); err != nil {
		return fmt.Errorf("unable to tag oci image %s %w", ref, err)
	}

	if c.metrics != nil {
		c.metrics.AddOCISyncDownloadBytes(copied)
		c.metrics.IncrementOCISyncDownloadCount()
	}

	return nil
}

// tags returns all store references of the cached artifacts.
func (c *Cache) tags(ctx context.Context) ([]string, error) {
	var result []string
	err := c.store.Tags(ctx, "", func(tags []string) error {
		result = append(result, tags...)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list oci store tags %w", err)
	}
	return result, nil
}

// resolve resolves a store reference of the given repository, which is a tag or a digest.
// A digest is only resolved if it is part of an artifact of the repository.
func (c *Cache) resolve(ctx context.Context, repository, reference string) (ocispec.Descriptor, error) {
	dgst, err := digest.Parse(reference)
	if err != nil {
		return c.store.Resolve(ctx, repository+":"+reference)
	}

	tags, err := c.tags(ctx)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	for _, tag := range tags {
		if !strings.HasPrefix(tag, repository+":") && !strings.HasPrefix(tag, repository+"@") {
			continue
		}
		root, err := c.store.Resolve(ctx, tag)
		if err != nil {
			return ocispec.Descriptor{}, err
		}
		var found *ocispec.Descriptor
		err = walk(ctx, c.store, root, func(d ocispec.Descriptor) {
			if d.Digest == dgst && found == nil {
				found = &d
			}
		})
		if err != nil {
			return ocispec.Descriptor{}, err
		}
		if found != nil {
			return *found, nil
		}
	}

	return ocispec.Descriptor{}, fmt.Errorf("%s@%s: %w", repository, dgst, errdef.ErrNotFound)
}

// blobPath returns the path of the blob with the given digest in the OCI image layout.
func (c *Cache) blobPath(dgst digest.Digest) string {
	return filepath.Join(c.root, ocispec.ImageBlobsDir, dgst.Algorithm().String(), dgst.Encoded())
}

// hasRepository returns true if an artifact of the given repository is cached.
func (c *Cache) hasRepository(ctx context.Context, repository string) (bool, error) {
	tags, err := c.tags(ctx)
	if err != nil {
		return false, err
	}
	for _, tag := range tags {
		if strings.HasPrefix(tag, repository+":") || strings.HasPrefix(tag, repository+"@") {
			return true, nil
		}
	}
	return false, nil
}

// isOSLayer returns true if the digest is an os image layer of a cached artifact.
func (c *Cache) isOSLayer(dgst digest.Digest) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.osLayers[dgst]
}

func (c *Cache) refreshOSLayers(ctx context.Context) error {
	tags, err := c.tags(ctx)
	if err != nil {
		return err
	}

	layers := map[digest.Digest]bool{}
	for _, tag := range tags {
		root, err := c.store.Resolve(ctx, tag)
		if err != nil {
			return fmt.Errorf("unable to resolve oci image %s %w", tag, err)
		}
		err = walk(ctx, c.store, root, func(d ocispec.Descriptor) {
			if d.MediaType == OSImageLayerMediaType {
				layers[d.Digest] = true
			}
		})
		if err != nil {
			return fmt.Errorf("unable to walk oci image %s %w", tag, err)
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.osLayers = layers
	return nil
}

func (c *Cache) printSyncPlan(plan *syncPlan) error {
	var (
		size int64
		data [][]string
	)
	for _, ref := range plan.remove {
		data = append(data, []string{ref, "", "", "delete"})
	}
	for _, img := range plan.keep {
		size += img.Size()
		data = append(data, []string{img.Reference.StoreReference, img.Root.Digest.String(), units.HumanSize(float64(img.Size())), "keep"})
	}
	for _, img := range plan.download {
		size += img.Size()
		data = append(data, []string{img.Reference.StoreReference, img.Root.Digest.String(), units.HumanSize(float64(img.Size())), "download"})
	}
	sort.SliceStable(data, func(i, j int) bool { return data[i][0] < data[j][0] })

	c.log.Info("oci sync plan", "amount", len(plan.keep)+len(plan.download), "cache-size-after-sync", units.BytesSize(float64(size)))
	table := tablewriter.NewWriter(c.planOutput)
	table.Header([]string{"Reference", "Digest", "Size", "Action"})
	if err := table.Bulk(data); err != nil {
		return err
	}
	return table.Render()
}
