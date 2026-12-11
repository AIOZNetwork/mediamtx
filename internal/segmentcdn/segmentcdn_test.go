package segmentcdn

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeUploader stores what it is given in memory. failUploads makes the next
// uploads fail; failDelete makes deletes fail.
type fakeUploader struct {
	mu          sync.Mutex
	failUploads int
	uploads     []string
	deleted     []string
	n           int
}

func (u *fakeUploader) UploadFile(_ context.Context, localPath, remoteKey, _ string) (string, error) {
	u.mu.Lock()
	defer u.mu.Unlock()

	if _, err := os.Stat(localPath); err != nil {
		return "", err
	}

	u.uploads = append(u.uploads, remoteKey)
	if u.failUploads > 0 {
		u.failUploads--

		return "", errors.New("depin: connection reset")
	}

	u.n++

	return "file-" + string(rune('a'+u.n-1)), nil
}

func (u *fakeUploader) DeleteFile(_ context.Context, fileID string) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.deleted = append(u.deleted, fileID)

	return nil
}

type offsetUploader struct{ *fakeUploader }

func (u *offsetUploader) UploadFileWithOffset(ctx context.Context, localPath, remoteKey, contentType string) (string, *int64, error) {
	id, err := u.UploadFile(ctx, localPath, remoteKey, contentType)
	offset := int64(37)
	return id, &offset, err
}

func TestRecord_StoresVerifiedOffset(t *testing.T) {
	up, ledger := &offsetUploader{&fakeUploader{}}, &memLedger{}
	path := filepath.Join(t.TempDir(), "a.mp4")
	writeSegment(t, path, 100)
	w := &Writer{Uploader: func(context.Context, string) (Uploader, error) { return up, nil }, Ledger: ledger}
	require.NoError(t, w.Record(context.Background(), "live1", path, time.Second))
	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	require.NotNil(t, row.CDNOffset)
	require.EqualValues(t, 37, *row.CDNOffset)
}

func (u *fakeUploader) uploadCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()

	return len(u.uploads)
}

// memLedger keeps segments in memory; saveErr is returned by Save.
type memLedger struct {
	mu      sync.Mutex
	rows    map[string]Segment
	saveErr error
	// failSaves makes the next n Save calls fail, then they succeed.
	failSaves int
	saves     int
}

func (l *memLedger) key(stream, name string) string { return stream + "|" + name }

func (l *memLedger) Get(stream, name string) (*Segment, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	row, ok := l.rows[l.key(stream, name)]
	if !ok {
		return nil, nil
	}

	return &row, nil
}

func (l *memLedger) Save(seg Segment) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.saves++
	if l.failSaves > 0 {
		l.failSaves--

		return errors.New("database blip")
	}
	if l.saveErr != nil {
		return l.saveErr
	}
	if l.rows == nil {
		l.rows = map[string]Segment{}
	}
	l.rows[l.key(seg.Stream, seg.Name)] = seg

	return nil
}

func (l *memLedger) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.rows)
}

func writeSegment(t *testing.T, path string, size int) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, make([]byte, size), 0o600))
}

func newWriter(up *fakeUploader, ledger *memLedger) *Writer {
	return &Writer{
		Uploader: func(context.Context, string) (Uploader, error) { return up, nil },
		Ledger:   ledger,
		SaveWait: time.Nanosecond, // no real waiting in tests
	}
}

func TestRecord_UploadsThenWritesRow(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{}
	path := filepath.Join(t.TempDir(), "live1", "2026-11-25_10-00-00-000000.mp4")
	writeSegment(t, path, 2048)

	err := newWriter(up, ledger).Record(context.Background(), "live1", path, 10*time.Second)

	require.NoError(t, err)
	row, err := ledger.Get("live1", "2026-11-25_10-00-00-000000.mp4")
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, "file-a", row.FileID)
	require.Nil(t, row.CDNOffset)
	require.EqualValues(t, 2048, row.SizeBytes)
	require.EqualValues(t, 10000, row.DurationMS)
	require.Equal(t, StatusUploaded, row.Status)
	require.Equal(t, []string{"live1/2026-11-25_10-00-00-000000.mp4"}, up.uploads)
}

// The hook can fire twice for one segment, and the sweeper can find a segment
// the hook already handled. One segment is one row and one upload.
func TestRecord_TwiceCreatesOneRow(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{}
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)
	w := newWriter(up, ledger)

	require.NoError(t, w.Record(context.Background(), "live1", path, time.Second))
	require.NoError(t, w.Record(context.Background(), "live1", path, time.Second))

	require.Equal(t, 1, ledger.count())
	require.Equal(t, 1, up.uploadCount(), "the second call did not upload again")
}

// A file with no row would sit on the CDN for ever, so a failed row deletes it.
func TestRecord_RowFailsThenDeletesTheUploadedFile(t *testing.T) {
	up := &fakeUploader{}
	ledger := &memLedger{saveErr: errors.New("database went away")}
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)

	err := newWriter(up, ledger).Record(context.Background(), "live1", path, time.Second)

	require.Error(t, err)
	require.Equal(t, []string{"file-a"}, up.deleted)
}

// One failed write is a blip, not a reason to upload the segment again: the
// write is tried again in place, and the file stays.
func TestRecord_RowBlipIsRetriedInPlaceWithoutUploadingAgain(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{failSaves: 2}
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)

	err := newWriter(up, ledger).Record(context.Background(), "live1", path, time.Second)

	require.NoError(t, err)
	require.Equal(t, 1, up.uploadCount(), "the segment was not uploaded again")
	require.Empty(t, up.deleted, "and the file was not deleted")
	require.Equal(t, 3, ledger.saves, "two failures and the try that worked")
	require.Equal(t, 1, ledger.count())
}

// After the third failed write the file is deleted (it has no row) and the
// error goes back, so the sweeper takes the segment from the start.
func TestRecord_RowRetriesThreeTimesThenDeletesTheFile(t *testing.T) {
	up := &fakeUploader{}
	ledger := &memLedger{saveErr: errors.New("database went away")}
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)

	err := newWriter(up, ledger).Record(context.Background(), "live1", path, time.Second)

	require.Error(t, err)
	require.Equal(t, 3, ledger.saves, "exactly three writes")
	require.Equal(t, []string{"file-a"}, up.deleted)
}

func TestRecord_UploadFailsLeavesNoRow(t *testing.T) {
	up, ledger := &fakeUploader{failUploads: 1}, &memLedger{}
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)

	err := newWriter(up, ledger).Record(context.Background(), "live1", path, time.Second)

	require.Error(t, err)
	require.Zero(t, ledger.count(), "the sweeper retries it: it has no row")
	require.Empty(t, up.deleted)
}

func TestRecord_RemembersTheLargestSegment(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{}
	dir := t.TempDir()
	w := newWriter(up, ledger)

	for i, size := range []int{500, 9000, 700} {
		path := filepath.Join(dir, "live1", string(rune('a'+i))+".mp4")
		writeSegment(t, path, size)
		require.NoError(t, w.Record(context.Background(), "live1", path, time.Second))
	}

	require.EqualValues(t, 9000, w.LargestSegment())
}

// ---- sweeper ----

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

func newSweeper(t *testing.T, up *fakeUploader, ledger *memLedger, c *clock) (*Sweeper, string) {
	t.Helper()

	root := t.TempDir()

	return &Sweeper{
		Writer:      newWriter(up, ledger),
		Root:        root,
		Quiet:       15 * time.Second,
		MaxAttempts: 8,
		Now:         c.Now,
	}, root
}

// oldSegment writes a segment whose last write was long enough ago to be done.
func oldSegment(t *testing.T, path string, c *clock, size int) {
	t.Helper()

	writeSegment(t, path, size)
	past := c.now.Add(-time.Minute)
	require.NoError(t, os.Chtimes(path, past, past))
}

func TestSweep_UploadsSegmentsOnDiskMissingFromTheLedger(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "a.mp4"), c, 100)
	oldSegment(t, filepath.Join(root, "live2", "b.mp4"), c, 100)

	require.NoError(t, sw.SweepOnce(context.Background()))

	require.Equal(t, 2, ledger.count())
	got, err := ledger.Get("live2", "b.mp4")
	require.NoError(t, err)
	require.Equal(t, StatusUploaded, got.Status)
	require.Equal(t, "live2", got.Stream, "the stream is the folder under the recordings root")
}

func TestSweep_SkipsASegmentAlreadyInTheLedger(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "a.mp4"), c, 100)

	require.NoError(t, sw.SweepOnce(context.Background()))
	require.NoError(t, sw.SweepOnce(context.Background()))

	require.Equal(t, 1, up.uploadCount())
}

// A segment is written until the recorder closes it. Uploading it earlier would
// store half a file and call it done.
func TestSweep_SkipsAFileStillBeingWritten(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	writeSegment(t, filepath.Join(root, "live1", "writing.mp4"), 100) // modified just now

	require.NoError(t, sw.SweepOnce(context.Background()))

	require.Zero(t, up.uploadCount())
	require.Zero(t, ledger.count())
}

func TestSweep_IgnoresEmptyFilesAndOtherExtensions(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "empty.mp4"), c, 0)
	oldSegment(t, filepath.Join(root, "live1", "notes.txt"), c, 100)

	require.NoError(t, sw.SweepOnce(context.Background()))

	require.Zero(t, up.uploadCount())
}

// After a failed try the segment is left alone for 30 s, then 1 min, then 2 min,
// and 2 min from then on, so a CDN that is down is not hammered.
func TestSweep_BacksOff30s1m2mAndStopsAfter8(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{failUploads: 99}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "a.mp4"), c, 100)

	wantWaits := []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute,
		2 * time.Minute, 2 * time.Minute, 2 * time.Minute, 2 * time.Minute,
	}

	require.NoError(t, sw.SweepOnce(context.Background()))
	require.Equal(t, 1, up.uploadCount())

	for i, wait := range wantWaits {
		row, err := ledger.Get("live1", "a.mp4")
		require.NoError(t, err)
		require.Equal(t, StatusPending, row.Status, "after try %d", i+1)
		require.Equal(t, i+1, row.Attempts)
		require.WithinDuration(t, c.now.Add(wait), *row.NextAttemptAt, time.Millisecond, "wait after try %d", i+1)

		// Just before the wait is over: nothing happens.
		c.now = row.NextAttemptAt.Add(-time.Second)
		before := up.uploadCount()
		require.NoError(t, sw.SweepOnce(context.Background()))
		require.Equal(t, before, up.uploadCount(), "too early after try %d", i+1)

		// When it is over: one more try.
		c.now = *row.NextAttemptAt
		require.NoError(t, sw.SweepOnce(context.Background()))
		require.Equal(t, before+1, up.uploadCount())
	}

	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	require.Equal(t, 8, row.Attempts)
	require.Equal(t, StatusFailed, row.Status, "the eighth failure is the last")
}

func TestSweep_AfterEightMarksFailedAndKeepsTheLocalFile(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{failUploads: 99}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	path := filepath.Join(root, "live1", "a.mp4")
	oldSegment(t, path, c, 100)

	for range 8 {
		require.NoError(t, sw.SweepOnce(context.Background()))
		if row, _ := ledger.Get("live1", "a.mp4"); row != nil && row.NextAttemptAt != nil {
			c.now = *row.NextAttemptAt
		}
	}
	tries := up.uploadCount()
	require.NoError(t, sw.SweepOnce(context.Background()))

	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	require.Equal(t, StatusFailed, row.Status)
	require.NotEmpty(t, row.LastError, "the reason is kept for the alert")
	require.Equal(t, tries, up.uploadCount(), "a failed segment is not tried again")
	_, statErr := os.Stat(path)
	require.NoError(t, statErr, "the local file is kept so nothing is lost")
}

func TestSweep_ASuccessAfterFailuresIsRecordedAsUploaded(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{failUploads: 2}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "a.mp4"), c, 100)

	for range 3 {
		require.NoError(t, sw.SweepOnce(context.Background()))
		if row, _ := ledger.Get("live1", "a.mp4"); row != nil && row.NextAttemptAt != nil {
			c.now = *row.NextAttemptAt
		}
	}

	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	require.Equal(t, StatusUploaded, row.Status)
	require.Equal(t, "file-a", row.FileID)
}

func TestSweep_FindsASegmentInANestedStreamPath(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live", "abc", "a.mp4"), c, 100)

	require.NoError(t, sw.SweepOnce(context.Background()))

	row, err := ledger.Get("live/abc", "a.mp4")
	require.NoError(t, err)
	require.NotNil(t, row, "a recordPath with a slash in %path is kept whole as the stream")
}

// The API marks a row consumed once it has joined the recording and deleted the CDN
// files. The local .mp4 is still on disk for recordDeleteAfter, so a file whose row
// says consumed must not be uploaded again: that put every segment back on the CDN.
func TestSweep_SkipsASegmentTheAPIHasConsumed(t *testing.T) {
	c := &clock{now: time.Now()}
	up, ledger := &fakeUploader{}, &memLedger{}
	sw, root := newSweeper(t, up, ledger, c)
	oldSegment(t, filepath.Join(root, "live1", "a.mp4"), c, 100)
	require.NoError(t, sw.SweepOnce(context.Background()))
	require.Equal(t, 1, up.uploadCount())

	row, err := ledger.Get("live1", "a.mp4")
	require.NoError(t, err)
	row.Status, row.FileID = StatusConsumed, ""
	require.NoError(t, ledger.Save(*row))

	require.NoError(t, sw.SweepOnce(context.Background()))

	require.Equal(t, 1, up.uploadCount(), "a consumed segment is not uploaded again")
}

// The recorder's own callback can also see a segment again (a restarted stream
// server records its folder anew). Same rule.
func TestRecord_ASegmentTheAPIHasConsumedIsNotUploadedAgain(t *testing.T) {
	up, ledger := &fakeUploader{}, &memLedger{}
	w := newWriter(up, ledger)
	path := filepath.Join(t.TempDir(), "live1", "a.mp4")
	writeSegment(t, path, 100)
	require.NoError(t, ledger.Save(Segment{Stream: "live1", Name: "a.mp4", Status: StatusConsumed}))

	require.NoError(t, w.Record(context.Background(), "live1", path, time.Second))

	require.Zero(t, up.uploadCount())
}
