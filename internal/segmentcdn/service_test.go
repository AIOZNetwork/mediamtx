package segmentcdn

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bluenviron/mediamtx/internal/hlss3uploader"
)

// fakeProvider is a storage provider that can also delete one file.
type fakeProvider struct {
	hlss3uploader.StorageProvider
	up     *fakeUploader
	closed bool
}

func (p *fakeProvider) UploadFile(ctx context.Context, l, r, c string) (string, error) {
	return p.up.UploadFile(ctx, l, r, c)
}
func (p *fakeProvider) DeleteFile(ctx context.Context, id string) error {
	return p.up.DeleteFile(ctx, id)
}
func (p *fakeProvider) Close() error { p.closed = true; return nil }

// plainProvider cannot delete a single file (s3).
type plainProvider struct{ hlss3uploader.StorageProvider }

func (plainProvider) Name() string { return "s3" }
func (plainProvider) Close() error { return nil }

type selectorLog struct {
	mu      sync.Mutex
	streams []string
	made    []*fakeProvider
}

func (s *selectorLog) selectFn(up *fakeUploader) func(context.Context, hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error) {
	return func(_ context.Context, cfg hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.streams = append(s.streams, cfg.StreamName)
		p := &fakeProvider{up: up}
		s.made = append(s.made, p)

		return p, nil
	}
}

type offsetProvider struct{ *fakeProvider }

func (p *offsetProvider) UploadFileWithOffset(ctx context.Context, l, r, c string) (string, *int64, error) {
	id, err := p.UploadFile(ctx, l, r, c)
	offset := int64(23)
	return id, &offset, err
}

func TestProviderCache_PreservesProviderOffset(t *testing.T) {
	provider := &offsetProvider{&fakeProvider{up: &fakeUploader{}}}
	cache := NewProviderCache(hlss3uploader.StorageConfig{}, func(context.Context, hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error) {
		return provider, nil
	})
	ledger := &memLedger{}
	path := filepath.Join(t.TempDir(), "a.mp4")
	writeSegment(t, path, 100)
	w := &Writer{Uploader: cache.Get, Ledger: ledger}
	require.NoError(t, w.Record(context.Background(), "live", path, time.Second))
	row, err := ledger.Get("live", "a.mp4")
	require.NoError(t, err)
	require.NotNil(t, row.CDNOffset)
	require.EqualValues(t, 23, *row.CDNOffset)
}

// Recordings get a contract of their own. The HLS cleanup deletes the contract
// of "<stream>" 180 s after the HLS muxer closes; a recording under that
// contract would go with it.
func TestProviderCache_UsesAContractKeyOfItsOwn(t *testing.T) {
	log := &selectorLog{}
	cache := NewProviderCache(hlss3uploader.StorageConfig{}, log.selectFn(&fakeUploader{}))

	_, err := cache.Get(context.Background(), "live/abc")

	require.NoError(t, err)
	require.Equal(t, []string{"rec/live/abc"}, log.streams)
}

// A provider opens a client and a contract; one per segment would open a new
// connection every 10 seconds.
func TestProviderCache_ReusesOneProviderPerStream(t *testing.T) {
	log := &selectorLog{}
	cache := NewProviderCache(hlss3uploader.StorageConfig{}, log.selectFn(&fakeUploader{}))

	for range 5 {
		_, err := cache.Get(context.Background(), "s1")
		require.NoError(t, err)
	}
	_, err := cache.Get(context.Background(), "s2")
	require.NoError(t, err)

	require.Equal(t, []string{"rec/s1", "rec/s2"}, log.streams)
}

func TestProviderCache_RefusesAProviderThatCannotDeleteOneFile(t *testing.T) {
	cache := NewProviderCache(hlss3uploader.StorageConfig{},
		func(context.Context, hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error) {
			return plainProvider{}, nil
		})

	_, err := cache.Get(context.Background(), "s1")

	require.Error(t, err)
	require.Contains(t, err.Error(), "s3")
	require.Contains(t, err.Error(), "delete")
}

func TestProviderCache_ASelectErrorIsNotCached(t *testing.T) {
	calls := 0
	cache := NewProviderCache(hlss3uploader.StorageConfig{},
		func(context.Context, hlss3uploader.StorageConfig) (hlss3uploader.StorageProvider, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("coordinator unreachable")
			}

			return &fakeProvider{up: &fakeUploader{}}, nil
		})

	_, err := cache.Get(context.Background(), "s1")
	require.Error(t, err)
	_, err = cache.Get(context.Background(), "s1")

	require.NoError(t, err, "the next segment tries again")
}

func TestProviderCache_ClosesProvidersIdleTooLong(t *testing.T) {
	log := &selectorLog{}
	c := &clock{now: time.Now()}
	cache := NewProviderCache(hlss3uploader.StorageConfig{}, log.selectFn(&fakeUploader{}))
	cache.Now = c.Now
	_, _ = cache.Get(context.Background(), "old")
	c.now = c.now.Add(8 * time.Minute)
	_, _ = cache.Get(context.Background(), "fresh")
	c.now = c.now.Add(4 * time.Minute) // old: 12 min idle, fresh: 4 min

	cache.CloseIdle(10 * time.Minute)

	require.True(t, log.made[0].closed, "the stream idle for 12 minutes is closed")
	require.False(t, log.made[1].closed)

	_, _ = cache.Get(context.Background(), "old")
	require.Len(t, log.made, 3, "and a new provider is made if it comes back")
}

// ---- service ----

func newService(t *testing.T, up *fakeUploader, ledger *memLedger, root string) *Service {
	t.Helper()

	return &Service{
		Writer:      newWriter(up, ledger),
		Root:        root,
		Quiet:       15 * time.Second,
		Interval:    time.Hour, // the tests call SweepOnce themselves
		MaxInFlight: 2,
		RecordCtx:   context.Background(),
		MaxAttempts: 8,
	}
}

func TestService_OnSegmentCompleteRecordsInTheBackground(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{}
	root := t.TempDir()
	svc := newService(t, up, ledger, root)
	path := filepath.Join(root, "live1", "a.mp4")
	writeSegment(t, path, 100)

	svc.OnSegmentComplete(path, 10*time.Second)
	svc.Close()

	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	require.NotNil(t, row)
	require.EqualValues(t, 10000, row.DurationMS, "the callback knows the duration")
}

// The callback runs in the recorder's goroutine. If the CDN stalls, uploads must
// not pile up (each holds a whole segment in memory): past the limit the segment
// is left for the sweeper.
type blockingUploader struct {
	fakeUploader
	release chan struct{}
	started chan struct{}
}

func (b *blockingUploader) UploadFile(ctx context.Context, l, r, c string) (string, error) {
	b.started <- struct{}{}
	<-b.release

	return b.fakeUploader.UploadFile(ctx, l, r, c)
}

func TestService_PastTheInFlightLimitLeavesSegmentsForTheSweeper(t *testing.T) {
	up := &blockingUploader{release: make(chan struct{}), started: make(chan struct{}, 10)}
	ledger := &memLedger{}
	root := t.TempDir()
	svc := &Service{
		Writer: &Writer{
			Uploader: func(context.Context, string) (Uploader, error) { return up, nil },
			Ledger:   ledger, SaveWait: time.Nanosecond,
		},
		Root: root, MaxInFlight: 2, RecordCtx: context.Background(),
		Interval: time.Hour,
	}

	for i := range 5 {
		p := filepath.Join(root, "live1", string(rune('a'+i))+".mp4")
		writeSegment(t, p, 10)
		svc.OnSegmentComplete(p, time.Second)
	}
	<-up.started
	<-up.started
	close(up.release)
	svc.Close()

	require.Equal(t, 2, ledger.count(), "only two were taken; the other three wait for the sweeper")
}

func TestService_CloseWaitsForUploadsInFlight(t *testing.T) {
	up := &blockingUploader{release: make(chan struct{}), started: make(chan struct{}, 1)}
	ledger := &memLedger{}
	root := t.TempDir()
	svc := &Service{
		Writer: &Writer{
			Uploader: func(context.Context, string) (Uploader, error) { return up, nil },
			Ledger:   ledger, SaveWait: time.Nanosecond,
		},
		Root: root, MaxInFlight: 2, RecordCtx: context.Background(),
		Interval: time.Hour,
	}
	p := filepath.Join(root, "live1", "a.mp4")
	writeSegment(t, p, 10)
	svc.OnSegmentComplete(p, time.Second)
	<-up.started

	done := make(chan struct{})
	go func() { svc.Close(); close(done) }()

	select {
	case <-done:
		t.Fatal("Close returned while an upload was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(up.release)
	<-done
	require.Equal(t, 1, ledger.count())
}

func TestRootOf_TakesTheFolderBeforePath(t *testing.T) {
	for in, want := range map[string]string{
		"./recordings/%path/%Y-%m-%d_%H-%M-%S-%f": "./recordings",
		"/data/rec/%path/%s":                      "/data/rec",
		"/data/rec/live-%path/%s":                 "",
	} {
		got, err := RootOf(in)
		if want == "" {
			require.Error(t, err, in)

			continue
		}

		require.NoError(t, err, in)
		require.Equal(t, want, got, in)
	}
}

// A recordPath with a time token before %path puts the segments in a different
// folder every day; no single root covers them.
func TestRootOf_RefusesATimeTokenBeforePath(t *testing.T) {
	_, err := RootOf("./recordings/%Y/%path/%s")

	require.Error(t, err)
}

func TestRootOf_RefusesAPathWithoutPath(t *testing.T) {
	_, err := RootOf("./recordings/%s")

	require.Error(t, err)
}
