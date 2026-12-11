package segmentcdn

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/bluenviron/mediamtx/internal/hlss3uploader"
)

// recordingKeyPrefix is put in front of a stream's name to name its storage
// contract. The HLS segments of the same stream live under the contract named by
// the stream alone, and the HLS cleanup deletes that whole contract a few
// minutes after the HLS muxer closes. A recording under it would be deleted too.
const recordingKeyPrefix = "rec/"

// fileDeleter is what a provider needs, besides uploading, to be used here: to
// delete one file, so a file that has no ledger row does not stay for ever.
type fileDeleter interface {
	DeleteFile(ctx context.Context, fileID string) error
}

// SelectFunc builds a storage provider from a config; hlss3uploader's selector
// is the real one.
type SelectFunc func(ctx context.Context, cfg hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error)

type cachedProvider struct {
	provider hlss3uploader.StorageProvider
	uploader Uploader
	lastUsed time.Time
}

// ProviderCache keeps one storage provider per stream. A provider opens a
// client and finds or creates a contract, which is too much to do for every
// 10-second segment.
type ProviderCache struct {
	Base   hlss3uploader.StorageConfig
	Select SelectFunc
	Now    func() time.Time

	mu      sync.Mutex
	byKey   map[string]*cachedProvider
	closing bool
}

// NewProviderCache returns a cache that builds providers from base with sel.
func NewProviderCache(base hlss3uploader.StorageConfig, sel SelectFunc) *ProviderCache {
	return &ProviderCache{Base: base, Select: sel, byKey: map[string]*cachedProvider{}}
}

func (c *ProviderCache) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}

	return time.Now()
}

type providerUploader struct {
	hlss3uploader.StorageProvider
	fileDeleter
}

func (p providerUploader) UploadFileWithOffset(ctx context.Context, localPath, remoteKey, contentType string) (string, *int64, error) {
	if uploader, ok := p.StorageProvider.(OffsetUploader); ok {
		return uploader.UploadFileWithOffset(ctx, localPath, remoteKey, contentType)
	}
	fileID, err := p.UploadFile(ctx, localPath, remoteKey, contentType)
	return fileID, nil, err
}

// Get returns the uploader for a stream, building the provider the first time.
func (c *ProviderCache) Get(ctx context.Context, stream string) (Uploader, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.byKey[stream]; ok {
		entry.lastUsed = c.now()

		return entry.uploader, nil
	}

	cfg := c.Base
	cfg.StreamName = recordingKeyPrefix + stream

	provider, err := c.Select(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("storage provider for %q: %w", stream, err)
	}

	deleter, ok := provider.(fileDeleter)
	if !ok {
		_ = provider.Close()

		return nil, fmt.Errorf(
			"storage provider %q cannot delete a single file; "+
				"recordSegmentCDN needs one that can (depin)", provider.Name())
	}

	entry := &cachedProvider{
		provider: provider,
		uploader: providerUploader{StorageProvider: provider, fileDeleter: deleter},
		lastUsed: c.now(),
	}
	c.byKey[stream] = entry

	return entry.uploader, nil
}

// CloseIdle closes the providers not used for at least idle.
func (c *ProviderCache) CloseIdle(idle time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for key, entry := range c.byKey {
		if c.now().Sub(entry.lastUsed) >= idle {
			_ = entry.provider.Close()
			delete(c.byKey, key)
		}
	}
}

// CloseAll closes every provider.
func (c *ProviderCache) CloseAll() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for key, entry := range c.byKey {
		_ = entry.provider.Close()
		delete(c.byKey, key)
	}
}

// Service runs the CDN upload of recorded segments: the callback path and the
// sweeper that retries what the callback missed.
type Service struct {
	Writer *Writer
	// Root is the recordings directory; a segment's stream is its folder under it.
	Root string
	// Quiet and Interval are the sweeper's settings (15 s and 30 s by default).
	Quiet    time.Duration
	Interval time.Duration
	// MaxInFlight bounds the uploads started by the callback. Each holds a whole
	// segment in memory, so a stalled CDN must not let them pile up.
	MaxInFlight int
	MaxAttempts int
	// RecordCtx bounds the uploads; cancelling it ends them.
	RecordCtx context.Context
	// Providers, when set, is closed (idle ones every sweep) with the service.
	Providers *ProviderCache

	slots  chan struct{}
	wg     sync.WaitGroup
	cancel context.CancelFunc
	once   sync.Once
}

func (s *Service) init() {
	s.once.Do(func() {
		if s.MaxInFlight <= 0 {
			s.MaxInFlight = 4
		}

		if s.Quiet <= 0 {
			s.Quiet = 15 * time.Second
		}

		if s.Interval <= 0 {
			s.Interval = 30 * time.Second
		}

		if s.RecordCtx == nil {
			s.RecordCtx = context.Background()
		}

		s.slots = make(chan struct{}, s.MaxInFlight)
	})
}

// OnSegmentComplete is the recorder's callback. It returns at once: the upload
// runs on its own goroutine. When MaxInFlight uploads are already running the
// segment is left to the sweeper, which will find it on disk.
func (s *Service) OnSegmentComplete(segmentPath string, duration time.Duration) {
	s.init()

	select {
	case s.slots <- struct{}{}:
	default:
		slog.Warn("segmentcdn: too many uploads in flight; the sweeper will take this segment",
			slog.String("segment", segmentPath))

		return
	}

	s.wg.Add(1)

	go func() {
		defer s.wg.Done()
		defer func() { <-s.slots }()

		stream := streamOf(s.Root, segmentPath)

		if err := s.Writer.Record(s.RecordCtx, stream, segmentPath, duration); err != nil {
			// Not recorded as a failed try: the sweeper counts its own tries
			// from the first one it makes.
			slog.Warn("segmentcdn: upload failed; the sweeper will retry",
				slog.String("stream", stream), slog.Any("error", err))
		}
	}()
}

// Start runs the sweeper until Close.
func (s *Service) Start() {
	s.init()

	ctx, cancel := context.WithCancel(s.RecordCtx)
	s.cancel = cancel

	sweeper := &Sweeper{
		Writer: s.Writer, Root: s.Root, Quiet: s.Quiet, MaxAttempts: s.MaxAttempts,
	}

	s.wg.Add(1)

	go func() {
		defer s.wg.Done()

		ticker := time.NewTicker(s.Interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := sweeper.SweepOnce(ctx); err != nil && ctx.Err() == nil {
					slog.Warn("segmentcdn: sweep failed", slog.Any("error", err))
				}

				if s.Providers != nil {
					s.Providers.CloseIdle(10 * time.Minute)
				}
			}
		}
	}()
}

// Close stops the sweeper, waits for the uploads in flight and closes the
// providers.
func (s *Service) Close() {
	s.init()

	if s.cancel != nil {
		s.cancel()
	}

	s.wg.Wait()

	if s.Providers != nil {
		s.Providers.CloseAll()
	}
}

// RootOf is the recordings directory of a recordPath: the folder before
// "%path", where each stream gets a folder of its own. It refuses a recordPath
// where %path is not a whole folder, or where a time token comes before it,
// because the sweeper walks one directory and the stream is the folder under it.
func RootOf(recordPath string) (string, error) {
	i := strings.Index(recordPath, "%path")
	if i < 0 {
		return "", fmt.Errorf("recordPath %q has no %%path", recordPath)
	}

	before := recordPath[:i]
	if !strings.HasSuffix(before, "/") {
		return "", fmt.Errorf("recordPath %q: %%path must be a whole folder", recordPath)
	}

	if strings.Contains(before, "%") {
		return "", fmt.Errorf("recordPath %q: a token before %%path puts segments in a different root each time", recordPath)
	}

	root := strings.TrimSuffix(before, "/")
	if root == "" {
		root = "/"
	}

	return root, nil
}
