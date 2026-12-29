package metrics

import (
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const (
	formatLabel   = "format"
	formatTarball = "tarball"
	formatOCI     = "oci"
)

type ImageCollector struct {
	logger                  *slog.Logger
	reg                     *prometheus.Registry
	rootPath                string
	cacheMisses             *prometheus.GaugeVec
	cacheSyncDownloadBytes  *prometheus.GaugeVec
	cacheSyncDownloadCount  *prometheus.GaugeVec
	cacheDownloads          *prometheus.GaugeVec
	cacheUnsyncedImageCount func(float64)
	metalAPIImageCount      func(float64)
}

func MustImageMetrics(logger *slog.Logger, rootPath string) *ImageCollector {
	c := &ImageCollector{
		logger:   logger,
		rootPath: rootPath,
		reg:      prometheus.NewRegistry(),
	}

	cacheSize := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "current_cache_size",
		Help:        "Current size of the cache directory in bytes",
		ConstLabels: prometheus.Labels{formatLabel: formatTarball},
	}, c.cacheDirSize)

	cacheImageCount := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "cache_image_count",
		Help:        "Current amount of images in the cache (amount of files in cache directory excluding checksums)",
		ConstLabels: prometheus.Labels{formatLabel: formatTarball},
	}, c.cacheImageCount)

	cacheUnsyncedImageCount := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cache_unsynced_image_count",
		Help: "Amount of images from the metal-api not synced into the cache (due to expiration, cache size constraints, ...)",
	})
	c.cacheUnsyncedImageCount = cacheUnsyncedImageCount.Set

	metalImageCount := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "metal_api_image_count",
		Help: "Amount of images configured in the metal-api",
	})
	c.metalAPIImageCount = metalImageCount.Set

	c.cacheMisses = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cache_misses",
		Help: "Amount of cache misses during instance lifetime",
	}, []string{formatLabel})

	c.cacheSyncDownloadBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cache_sync_downloaded_image_bytes",
		Help: "Amount of bytes downloaded by the image cache during instance lifetime",
	}, []string{formatLabel})

	c.cacheSyncDownloadCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cache_sync_downloaded_image_count",
		Help: "Amount of images downloaded by the image cache during instance lifetime",
	}, []string{formatLabel})

	c.cacheDownloads = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cache_image_downloads",
		Help: "Amount of images downloaded from the image cache during instance lifetime",
	}, []string{formatLabel})

	// initialize the series of tarballs, which have always been there
	for _, v := range []*prometheus.GaugeVec{c.cacheMisses, c.cacheSyncDownloadBytes, c.cacheSyncDownloadCount, c.cacheDownloads} {
		v.WithLabelValues(formatTarball)
	}

	c.reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	c.reg.MustRegister(collectors.NewGoCollector())
	c.reg.MustRegister(cacheSize)
	c.reg.MustRegister(cacheImageCount)
	c.reg.MustRegister(cacheUnsyncedImageCount)
	c.reg.MustRegister(c.cacheMisses)
	c.reg.MustRegister(c.cacheSyncDownloadBytes)
	c.reg.MustRegister(c.cacheSyncDownloadCount)
	c.reg.MustRegister(c.cacheDownloads)
	c.reg.MustRegister(metalImageCount)

	return c
}

// EnableOCIMetrics registers the metrics of the OCI cache, which stores its artifacts in rootPath.
// count returns the amount of cached artifacts.
func (c *ImageCollector) EnableOCIMetrics(rootPath string, count func() (int, error)) {
	for _, v := range []*prometheus.GaugeVec{c.cacheMisses, c.cacheSyncDownloadBytes, c.cacheSyncDownloadCount, c.cacheDownloads} {
		v.WithLabelValues(formatOCI)
	}

	c.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "current_cache_size",
		Help:        "Current size of the cache directory in bytes",
		ConstLabels: prometheus.Labels{formatLabel: formatOCI},
	}, func() float64 {
		size, err := dirSize(rootPath)
		if err != nil {
			c.logger.Error("error collecting oci cache dir size metric", "error", err)
		}
		return float64(size)
	}))

	c.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "cache_image_count",
		Help:        "Current amount of images in the cache (amount of files in cache directory excluding checksums)",
		ConstLabels: prometheus.Labels{formatLabel: formatOCI},
	}, func() float64 {
		n, err := count()
		if err != nil {
			c.logger.Error("error collecting oci image cache count metric", "error", err)
		}
		return float64(n)
	}))
}

func (c *ImageCollector) cacheDirSize() float64 {
	size, err := dirSize(c.rootPath)

	if err != nil {
		c.logger.Error("error collecting cache dir size metric", "error", err)
	}

	return float64(size)
}

func (c *ImageCollector) cacheImageCount() float64 {
	count, err := fileCount(c.rootPath)

	if err != nil {
		c.logger.Error("error collecting image cache count metric", "error", err)
	}

	return float64(count)
}

func (c *ImageCollector) IncrementCacheMiss() {
	c.cacheMisses.WithLabelValues(formatTarball).Inc()
}

func (c *ImageCollector) AddSyncDownloadImageBytes(b int64) {
	c.cacheSyncDownloadBytes.WithLabelValues(formatTarball).Add(float64(b))
}

func (c *ImageCollector) IncrementSyncDownloadImageCount() {
	c.cacheSyncDownloadCount.WithLabelValues(formatTarball).Inc()
}

func (c *ImageCollector) SetUnsyncedImageCount(b int) {
	c.cacheUnsyncedImageCount(float64(b))
}

func (c *ImageCollector) IncrementDownloads() {
	c.cacheDownloads.WithLabelValues(formatTarball).Inc()
}

func (c *ImageCollector) SetMetalAPIImageCount(b int) {
	c.metalAPIImageCount(float64(b))
}

// IncrementOCICacheMiss implements oci.ServeMetrics.
func (c *ImageCollector) IncrementOCICacheMiss() {
	c.cacheMisses.WithLabelValues(formatOCI).Inc()
}

// IncrementOCIDownloads implements oci.ServeMetrics.
func (c *ImageCollector) IncrementOCIDownloads() {
	c.cacheDownloads.WithLabelValues(formatOCI).Inc()
}

// AddOCISyncDownloadBytes implements oci.SyncMetrics.
func (c *ImageCollector) AddOCISyncDownloadBytes(n int64) {
	c.cacheSyncDownloadBytes.WithLabelValues(formatOCI).Add(float64(n))
}

// IncrementOCISyncDownloadCount implements oci.SyncMetrics.
func (c *ImageCollector) IncrementOCISyncDownloadCount() {
	c.cacheSyncDownloadCount.WithLabelValues(formatOCI).Inc()
}

func (c *ImageCollector) GetGatherer() prometheus.Gatherer {
	return c.reg
}
