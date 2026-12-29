package oci

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	retry "github.com/avast/retry-go/v5"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote"
)

// Image is an OCI artifact resolved in the origin registry.
type Image struct {
	Reference *Reference
	// Root is the descriptor the origin reference resolved to, a manifest or an image index.
	Root ocispec.Descriptor
	// Blobs contains the size of every node of the artifact, including the root.
	Blobs map[digest.Digest]int64

	source content.ReadOnlyStorage
}

// Size returns the size of all nodes of the artifact.
func (i *Image) Size() int64 {
	var size int64
	for _, s := range i.Blobs {
		size += s
	}
	return size
}

// RetryPolicy defines how often requests to the origin registry are retried.
type RetryPolicy struct {
	MaxAttempts  uint
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

// DefaultRetryPolicy is used if no retry policy is given.
var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts:  3,
	InitialDelay: 2 * time.Second,
	MaxDelay:     30 * time.Second,
}

// Resolver resolves OCI artifacts in their origin registry.
// Only anonymous pulls are supported.
type Resolver struct {
	log         *slog.Logger
	retryPolicy RetryPolicy
	// client is used to talk to the origin registries, defaults to the oras default client.
	client remote.Client
	// plainHTTP decides whether a registry is accessed via http instead of https.
	plainHTTP func(registry string) bool
}

type ResolverOption func(*Resolver)

// WithRetryPolicy sets the retry policy for requests to the origin registries.
func WithRetryPolicy(p RetryPolicy) ResolverOption {
	return func(r *Resolver) {
		r.retryPolicy = p
	}
}

// WithClient sets the client to talk to the origin registries and whether a registry is accessed via plain http.
func WithClient(client remote.Client, plainHTTP func(registry string) bool) ResolverOption {
	return func(r *Resolver) {
		r.client = client
		r.plainHTTP = plainHTTP
	}
}

func NewResolver(log *slog.Logger, opts ...ResolverOption) *Resolver {
	r := &Resolver{
		log:         log,
		retryPolicy: DefaultRetryPolicy,
		plainHTTP:   isLoopback,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Resolve resolves the origin reference and determines the size of all nodes of the artifact.
func (r *Resolver) Resolve(ctx context.Context, origin string) (*Image, error) {
	ref, err := ParseReference(origin)
	if err != nil {
		return nil, err
	}

	repo, err := r.repository(ref)
	if err != nil {
		return nil, err
	}

	img := &Image{
		Reference: ref,
		Blobs:     map[digest.Digest]int64{},
		source:    repo,
	}

	err = r.withRetry(ctx, "resolve", ref.String(), func() error {
		root, err := repo.Resolve(ctx, ref.Origin.Reference)
		if err != nil {
			return err
		}
		img.Root = root
		clear(img.Blobs)
		return walk(ctx, repo, root, func(desc ocispec.Descriptor) {
			img.Blobs[desc.Digest] = desc.Size
		})
	})
	if err != nil {
		return nil, fmt.Errorf("unable to resolve oci image %s %w", ref, err)
	}

	return img, nil
}

func (r *Resolver) repository(ref *Reference) (*remote.Repository, error) {
	repo, err := remote.NewRepository(ref.Origin.String())
	if err != nil {
		return nil, fmt.Errorf("invalid oci image reference %s %w", ref, err)
	}
	repo.PlainHTTP = r.plainHTTP(ref.Origin.Registry)
	if r.client != nil {
		repo.Client = r.client
	}
	return repo, nil
}

func (r *Resolver) withRetry(ctx context.Context, operation, image string, fn func() error) error {
	return withRetry(ctx, r.log, r.retryPolicy, operation, image, fn)
}

func withRetry(ctx context.Context, log *slog.Logger, policy RetryPolicy, operation, image string, fn func() error) error {
	return retry.New(
		retry.Context(ctx),
		retry.Attempts(max(policy.MaxAttempts, 1)),
		retry.Delay(policy.InitialDelay),
		retry.MaxDelay(policy.MaxDelay),
		retry.DelayType(retry.BackOffDelay),
		retry.LastErrorOnly(true),
		retry.RetryIf(isRetryable),
		retry.OnRetry(func(attempt uint, err error) {
			log.Warn("oci registry operation failed, retrying", "operation", operation, "image", image, "attempt", attempt+1, "max-attempts", policy.MaxAttempts, "error", err)
		}),
	).Do(fn)
}

func isRetryable(err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return false
	case errors.Is(err, errdef.ErrNotFound):
		return false
	default:
		return true
	}
}

// walk calls fn for desc and all of its successors, every node is visited once.
func walk(ctx context.Context, fetcher content.Fetcher, desc ocispec.Descriptor, fn func(ocispec.Descriptor)) error {
	seen := map[digest.Digest]bool{}
	var visit func(ocispec.Descriptor) error
	visit = func(d ocispec.Descriptor) error {
		if seen[d.Digest] {
			return nil
		}
		seen[d.Digest] = true
		fn(d)

		successors, err := content.Successors(ctx, fetcher, d)
		if err != nil {
			return fmt.Errorf("unable to fetch successors of %s %w", d.Digest, err)
		}
		for _, s := range successors {
			if err := visit(s); err != nil {
				return err
			}
		}
		return nil
	}
	return visit(desc)
}

// isLoopback returns true if registry, which may contain a port, is localhost or a loopback address.
// Such registries are accessed via plain http, same as in metal-hammer.
func isLoopback(registry string) bool {
	host := registry
	if h, _, err := net.SplitHostPort(registry); err == nil {
		host = h
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
