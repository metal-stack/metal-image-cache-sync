// Package oci caches OS images which are stored as OCI artifacts and serves them
// as read-only registry, which is used by metal-hammer as mirror.
package oci

import (
	"fmt"
	"strings"

	"oras.land/oras-go/v2/registry"
)

const (
	// Prefix marks an image url as reference to an OCI artifact in a registry.
	Prefix = "oci://"
	// OSImageLayerMediaType is the media type of the layer which contains the lz4 compressed os image tarball.
	OSImageLayerMediaType = "application/vnd.metal-stack.os-image.tar.lz4"
)

// IsOCI returns true if the given image url references an OCI artifact.
func IsOCI(url string) bool {
	return strings.HasPrefix(url, Prefix)
}

// Reference is an OCI artifact of an origin registry and where it is served on the mirror.
type Reference struct {
	// Origin is the reference in the origin registry.
	Origin registry.Reference
	// Repository is the repository on the mirror, which is the origin registry followed by the origin repository.
	Repository string
	// StoreReference is the reference of the artifact in the local oci store,
	// <repository>:<tag> or <repository>@<digest>.
	StoreReference string
}

// ParseReference parses an origin reference, which may be prefixed with oci://.
//
// An artifact <registry>/<repository>:<tag> of the origin is served by the mirror as
// <mirror>/<registry>/<repository>:<tag>. This must be in line with metal-hammer.
// An error is returned if the origin cannot be served by the mirror,
// e.g. if the origin registry contains a port, which is not allowed in a repository path.
func ParseReference(origin string) (*Reference, error) {
	origin = strings.TrimPrefix(origin, Prefix)

	ref, err := registry.ParseReference(origin)
	if err != nil {
		return nil, fmt.Errorf("invalid oci image reference %q %w", origin, err)
	}
	if ref.Reference == "" {
		return nil, fmt.Errorf("invalid oci image reference %q tag or digest is required", origin)
	}

	mirrored := registry.Reference{
		Registry:   "mirror",
		Repository: ref.Registry + "/" + ref.Repository,
		Reference:  ref.Reference,
	}
	if err := mirrored.ValidateRepository(); err != nil {
		return nil, fmt.Errorf("oci image reference %q cannot be served by a mirror %w", origin, err)
	}

	r := &Reference{
		Origin:     ref,
		Repository: mirrored.Repository,
	}
	if _, err := ref.Digest(); err == nil {
		r.StoreReference = r.Repository + "@" + ref.Reference
	} else {
		r.StoreReference = r.Repository + ":" + ref.Reference
	}

	return r, nil
}

// String returns the origin reference.
func (r *Reference) String() string {
	return r.Origin.String()
}
