# metal-image-cache-sync

Intelligently syncs metal-stack images into a partition in order to speed up machine provisioning and reduce internet traffic.

## OCI Images

OS images whose url in the metal-apiserver starts with `oci://` (see [metal-images](https://github.com/metal-stack/metal-images)) are synced into an [OCI image layout](https://github.com/opencontainers/image-spec/blob/main/image-layout.md) in `<cache-root-path>/oci`. They share the cache size and the minimum and maximum images per name with the tarball images, blobs shared by several artifacts are counted once. Tags are resolved in their origin registry on every sync, an artifact is downloaded again if its tag moved to another digest. Only anonymous pulls are supported.

The cached artifacts are served by a read-only registry on `--oci-cache-bind-address`, which [metal-hammer](https://github.com/metal-stack/metal-hammer) uses as mirror if `OCI_MIRROR` is set on the kernel commandline of the partition. The origin registry is the first path segment of the repository on the mirror, e.g. `oci://ghcr.io/metal-stack/os/ubuntu:24.04` is served as:

```
GET /v2/ghcr.io/metal-stack/os/ubuntu/manifests/24.04
GET /v2/ghcr.io/metal-stack/os/ubuntu/blobs/<digest>
```

Only `GET` and `HEAD` of `/v2/`, manifests and blobs are supported. A missing artifact responds with `404`, metal-hammer pulls it from its origin then. Origin registries with a port cannot be mirrored.

The OCI cache can be disabled with `--enable-oci-cache=false`.
