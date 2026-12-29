package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	apiclient "github.com/metal-stack/api/go/client"
	apiv2 "github.com/metal-stack/api/go/metalstack/api/v2"

	synclister "github.com/metal-stack/metal-image-cache-sync/cmd/internal/determine-sync-images"
	"github.com/metal-stack/metal-image-cache-sync/cmd/internal/metrics"
	"github.com/metal-stack/metal-image-cache-sync/cmd/internal/sync"
	"github.com/metal-stack/metal-image-cache-sync/pkg/api"
	"github.com/metal-stack/metal-image-cache-sync/pkg/oci"
	"github.com/metal-stack/metal-image-cache-sync/pkg/utils"
	"github.com/metal-stack/v"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/robfig/cron/v3"
	"github.com/spf13/afero"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"sigs.k8s.io/controller-runtime/pkg/manager/signals"
)

const (
	moduleName  = "metal-image-cache-sync"
	cfgFileType = "yaml"
)

var (
	cfgFile string
	lister  *synclister.SyncLister
	syncer  *sync.Syncer
	// ociCache is nil if the oci cache is disabled
	ociCache *oci.Cache
	logger   *slog.Logger
	stop     context.Context
)

var rootCmd = &cobra.Command{
	Use:           moduleName,
	Short:         "a service that sync latest metal-stack images to a partition local image cache",
	Version:       v.V.String(),
	SilenceErrors: true,
	SilenceUsage:  true,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		initConfig()
		initLogging()
		initSignalHandlers()
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		return run()
	},
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func init() {
	rootCmd.Flags().String("log-level", "info", "sets the application log level")

	rootCmd.Flags().String("image-store", "metal-stack.io", "url to the image store")
	rootCmd.Flags().String("image-store-bucket", "images", "bucket of the image store")

	rootCmd.Flags().String("metal-apiserver-url", "", "url of the metal-apiserver")
	rootCmd.Flags().String("metal-apiserver-token-path", "", "path to the file with the token to talk to the metal-apiserver (requires image.list and partition.list and token.refresh access)")

	rootCmd.Flags().String("schedule", "*/10 * * * *", "cron sync schedule")
	rootCmd.Flags().Bool("dry-run", false, "does not download any images, useful for development purposes")

	rootCmd.Flags().String("max-cache-size", "10G", "maximum size that the cache should have in the end (can exceed if min amount of images for all image variants is reached)")
	rootCmd.Flags().Int("min-images-per-name", 3, "minimum amount of images to keep of an image variant")
	rootCmd.Flags().Int("max-images-per-name", -1, "maximum amount of images to cache for an image variant, unlimited if less than zero")

	rootCmd.Flags().Uint("expiration-grace-period", 0, "the amount of days to still sync images even if they have already expired in the metal-api (defaults to zero)")

	rootCmd.Flags().String("cache-root-path", "/var/lib/metal-image-cache-sync", "root path of where to store the cached entities")

	rootCmd.Flags().String("image-cache-bind-address", "0.0.0.0:3000", "image cache http server bind address")

	rootCmd.Flags().Bool("enable-kernel-cache", true, "enables caching kernels used for PXE booting inside partitions")
	rootCmd.Flags().String("kernel-cache-bind-address", "0.0.0.0:3001", "kernel cache http server bind address")

	rootCmd.Flags().Bool("enable-boot-image-cache", true, "enables caching initrd images used for PXE booting inside partitions")
	rootCmd.Flags().String("boot-image-cache-bind-address", "0.0.0.0:3002", "kernel cache http server bind address")

	rootCmd.Flags().Bool("enable-oci-cache", true, "enables caching os images which are oci artifacts (oci:// urls), served as read-only registry used by metal-hammer as mirror")
	rootCmd.Flags().String("oci-cache-bind-address", "0.0.0.0:3003", "oci cache registry bind address")

	rootCmd.Flags().StringSlice("excludes", []string{"/pull_requests/"}, "url paths to exclude from the sync")

	rootCmd.Flags().String("hostname", "", "hostname to set which is used as identifier in a ping command to the metal-apiserver")

	err := viper.BindPFlags(rootCmd.Flags())
	if err != nil {
		log.Fatalf("error setup root cmd: %v", err)
	}
}

func initLogging() {
	level := slog.LevelInfo
	if viper.IsSet("log-level") {
		levelVar := slog.LevelVar{}
		err := levelVar.UnmarshalText([]byte(viper.GetString("log-level")))
		if err != nil {
			log.Fatalf("can't initialize logger: %v", err)
		}
		level = levelVar.Level()
	}

	jsonHandler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	logger = slog.New(jsonHandler)
}

func initConfig() {
	viper.SetEnvPrefix("METAL_IMAGE_CACHE_SYNC")
	viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	viper.AutomaticEnv()

	viper.SetConfigType(cfgFileType)

	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
		if err := viper.ReadInConfig(); err != nil {
			log.Fatalf("config file path set explicitly, but unreadable: %v", err)
		}
	} else {
		viper.SetConfigName("config")
		viper.AddConfigPath("/etc/" + moduleName)
		viper.AddConfigPath("$HOME/." + moduleName)
		viper.AddConfigPath(".")
		if err := viper.ReadInConfig(); err != nil {
			usedCfg := viper.ConfigFileUsed()
			if usedCfg != "" {
				log.Fatalf("config file %s unreadable: %v", usedCfg, err)
			}
		}
	}
}

func initSignalHandlers() {
	stop = signals.SetupSignalHandler()
}

func run() error {
	fs := afero.NewOsFs()

	c, err := api.NewConfig()
	if err != nil {
		logger.Error("error reading config", "error", err)
		return err
	}

	err = c.Validate(fs)
	if err != nil {
		logger.Error("error validating config", "error", err)
		return err
	}

	tokenPersister, err := apiclient.NewFilesystemTokenPersister(c.MetalAPIServerTokenPath)
	if err != nil {
		logger.Error("error creating token persister", "error", err)
		return err
	}

	token, err := os.ReadFile(c.MetalAPIServerTokenPath)
	if err != nil {
		logger.Error("error reading token", "error", err)
		return err
	}

	dialConfig := &apiclient.DialConfig{
		BaseURL:   c.MetalAPIServerURL,
		Token:     strings.TrimSpace(string(token)),
		UserAgent: "metal-image-cache-sync",
		Log:       logger,
		TokenRenewal: &apiclient.TokenRenewal{
			PersistTokenFn: tokenPersister,
		},
	}

	mc, err := apiclient.New(dialConfig)
	if err != nil {
		logger.Error("error creating apiserver client", "error", err)
		return err
	}

	imageCollector := metrics.MustImageMetrics(logger.WithGroup("metrics"), c.GetImageRootPath())
	kernelCollector := metrics.MustKernelMetrics(logger.WithGroup("metrics"), c.GetKernelRootPath())
	bootImageCollector := metrics.MustBootImageMetrics(logger.WithGroup("metrics"), c.GetBootImageRootPath())

	s3Client := newS3Client(c.ImageStore)
	s3Downloader := transfermanager.New(s3Client, func(o *transfermanager.Options) {
		// ranged gets work for every object, also for those which were not uploaded with multipart
		o.GetObjectType = tmtypes.GetObjectRanges
	})

	var ociResolver *oci.Resolver
	if c.OCICacheEnabled {
		ociResolver = oci.NewResolver(logger.WithGroup("oci-resolver"))
		ociCache, err = oci.NewCache(logger.WithGroup("oci-cache"), c.GetOCIRootPath(), oci.DefaultRetryPolicy, imageCollector)
		if err != nil {
			logger.Error("cannot create oci cache", "error", err)
			return err
		}
		imageCollector.EnableOCIMetrics(ociCache.Root(), func() (int, error) {
			return ociCache.Count(context.Background())
		})
	}

	lister = synclister.NewSyncLister(logger.WithGroup("sync-lister"), mc, s3Client, ociResolver, imageCollector, c, stop)

	syncer, err = sync.NewSyncer(logger.WithGroup("syncer"), fs, s3Downloader, c, imageCollector, stop)
	if err != nil {
		logger.Error("cannot create syncer", "error", err)
		return err
	}

	cronjob := cron.New(cron.WithChain(
		cron.SkipIfStillRunning(utils.NewCronLogger(logger.WithGroup("cron"))),
	))

	id, err := cronjob.AddFunc(c.SyncSchedule, func() {
		err := runSync(c)
		if err != nil {
			logger.Error("error during sync", "error", err)
		}

		for _, e := range cronjob.Entries() {
			logger.Info("scheduling next sync", "at", e.Next.String())
		}
	})
	if err != nil {
		return fmt.Errorf("could not initialize cron schedule:%w", err)
	}

	handlers := []cacheFileHandler{newCacheFileHandler(c.ImageCacheBindAddress, c.GetImageRootPath(), imageCollector)}
	if c.KernelCacheEnabled {
		handlers = append(handlers, newCacheFileHandler(c.KernelCacheBindAddress, c.GetKernelRootPath(), kernelCollector))
	}
	if c.BootImageCacheEnabled {
		handlers = append(handlers, newCacheFileHandler(c.BootImageCacheBindAddress, c.GetBootImageRootPath(), bootImageCollector))
	}
	if ociCache != nil {
		handlers = append(handlers, cacheFileHandler{
			serveDir:    c.GetOCIRootPath(),
			handler:     oci.NewServer(ociCache, imageCollector),
			collector:   imageCollector,
			bindAddress: c.OCICacheBindAddress,
		})
	}

	logger.Info("start metal stack image sync", "version", v.V.String())

	var srvs []*http.Server
	for _, h := range handlers {
		router := http.NewServeMux()

		router.Handle("/metrics", promhttp.HandlerFor(h.collector.GetGatherer(), promhttp.HandlerOpts{}))
		router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			_, err := w.Write([]byte("HEALTHY"))
			if err != nil {
				logger.Error("health endpoint could not write response body", "error", err)
			}
		})
		router.Handle("/", h.handler)

		srv := http.Server{
			Addr:              h.bindAddress,
			Handler:           router,
			ReadHeaderTimeout: 1 * time.Minute,
		}

		srvs = append(srvs, &srv)

		go func() {
			logger.Info("starting to serve files", "bind-address", h.bindAddress, "directory", h.serveDir)
			err := srv.ListenAndServe()
			if err != nil {
				if errors.Is(err, http.ErrServerClosed) {
					log.Fatalf("error starting http server, shutting down... %v", err)
				}
			}
		}()

	}

	err = runSync(c)
	if err != nil {
		logger.Error("error during initial sync", "error", err)
	}
	cronjob.Start()
	logger.Info("scheduling next sync", "at", cronjob.Entry(id).Next.String())

	pingCfg := &apiclient.PingConfig{
		ComponentType: apiv2.ComponentType_COMPONENT_TYPE_METAL_IMAGE_CACHE_SYNC,
		StartedAt:     time.Now(),
		Version: apiv2.Version{
			Version:   v.Version,
			Revision:  v.Revision,
			GitSha1:   v.GitSHA1,
			BuildDate: v.BuildDate,
		},
	}

	hostname := viper.GetString("hostname")
	if hostname != "" {
		pingCfg.Identifier = &hostname
	}

	// Ping apiserver every 5min
	mc.Ping(stop, pingCfg)

	<-stop.Done()
	logger.Info("received stop signal, shutting down...")
	cronjob.Stop()

	for _, srv := range srvs {
		err = srv.Close()
		if err != nil {
			logger.Error("error shutting down http server", "error", err)
		}
	}

	return nil

}

type cacheFileHandler struct {
	serveDir     string
	serveHandler http.Handler
	// handler serves the requests besides /health and /metrics
	handler     http.Handler
	collector   metrics.DownloadCollector
	bindAddress string
}

func newCacheFileHandler(bindAddr, serveDir string, collector metrics.DownloadCollector) cacheFileHandler {
	c := cacheFileHandler{
		serveDir:     serveDir,
		serveHandler: http.FileServer(http.Dir(serveDir)),
		collector:    collector,
		bindAddress:  bindAddr,
	}
	c.handler = http.HandlerFunc(c.handle)
	return c
}

func (c *cacheFileHandler) handle(w http.ResponseWriter, r *http.Request) {
	logger.Info("serving cache download request", "url", r.URL.String(), "from", r.RemoteAddr)
	hw := utils.NewHTTPRedirectResponseWriter(w, r)
	c.serveHandler.ServeHTTP(hw, r)
	switch code := hw.GetStatus(); code {
	case http.StatusTemporaryRedirect:
		logger.Info("cache miss", "url", r.URL.String())
		c.collector.IncrementCacheMiss()
	case http.StatusOK:
		c.collector.IncrementDownloads()
	case 0:
		// occurs when just visiting directories through browser, swallow
	default:
		logger.Info("responded with error code for download", "url", r.URL.String(), "code", code)
	}
}

func runSync(c *api.Config) error {
	var (
		errs []error
		ctx  = context.Background()
	)

	err := func() error {
		syncImages, err := lister.DetermineImageSyncList(ctx)
		if err != nil {
			return fmt.Errorf("cannot gather images:%w", err)
		}

		var (
			converted api.CacheEntities
			ociImages []*oci.Image
		)
		for _, s := range syncImages {
			if s.OCI != nil {
				ociImages = append(ociImages, s.OCI)
				continue
			}
			converted = append(converted, s)
		}

		var errs []error
		err = syncer.Sync(c.GetImageRootPath(), converted)
		if err != nil {
			errs = append(errs, fmt.Errorf("error during image sync:%w", err))
		}

		if ociCache != nil {
			err = ociCache.Sync(ctx, ociImages, c.DryRun)
			if err != nil {
				errs = append(errs, fmt.Errorf("error during oci image sync:%w", err))
			}
		}

		return errors.Join(errs...)
	}()
	if err != nil {
		errs = append(errs, err)
	}

	err = func() error {
		syncKernels, err := lister.DetermineKernelSyncList(ctx)
		if err != nil {
			return fmt.Errorf("cannot kernel images:%w", err)
		}

		var converted api.CacheEntities
		for _, s := range syncKernels {
			converted = append(converted, s)
		}

		err = syncer.Sync(c.GetKernelRootPath(), converted)
		if err != nil {
			return fmt.Errorf("error during kernel sync:%w", err)
		}

		return nil
	}()
	if err != nil {
		errs = append(errs, err)
	}

	err = func() error {
		syncImages, err := lister.DetermineBootImageSyncList(ctx)
		if err != nil {
			return fmt.Errorf("cannot gather boot images:%w", err)
		}

		var converted api.CacheEntities
		for _, s := range syncImages {
			converted = append(converted, s)
		}

		err = syncer.Sync(c.GetBootImageRootPath(), converted)
		if err != nil {
			return fmt.Errorf("error during boot image sync:%w", err)
		}

		return nil
	}()
	if err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors occurred during sync: %v", errs)
	}

	return nil
}

func newS3Client(endpoint string) *s3.Client {
	if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}

	return s3.New(s3.Options{
		BaseEndpoint: &endpoint,
		Region:       "dummy", // we don't use AWS S3, we don't need a proper region
		Credentials:  aws.AnonymousCredentials{},
		// the image store is not necessarily AWS S3, only calculate and validate checksums when required
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		Retryer: retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = 4 // initial attempt + 3 retries
			o.Backoff = exponentialBackoff{minDelay: 10 * time.Second, maxDelay: 5 * time.Minute}
		}),
	})
}

type exponentialBackoff struct {
	minDelay time.Duration
	maxDelay time.Duration
}

func (b exponentialBackoff) BackoffDelay(attempt int, _ error) (time.Duration, error) {
	delay := b.minDelay << min(max(attempt-1, 0), 10)
	return min(delay, b.maxDelay), nil
}
