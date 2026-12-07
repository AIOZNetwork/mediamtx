package repository

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/bluenviron/mediamtx/internal/segmentcdn"
)

// Needs MTX_TEST_POSTGRES_DSN. The table comes from the aioz-stream migration
// 20261125000000_media_cdn_assembly; it is created here only when missing.
func recordingTestDB(t *testing.T) *gorm.DB {
	t.Helper()

	dsn := os.Getenv("MTX_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("MTX_TEST_POSTGRES_DSN not set")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	require.NoError(t, err)

	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS live_recording_segments (
		stream text NOT NULL, segment_name text NOT NULL, file_id text NOT NULL DEFAULT '',
		size_bytes bigint NOT NULL DEFAULT 0, duration_ms bigint NOT NULL DEFAULT 0,
		status text NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0,
		next_attempt_at timestamptz, last_error text NOT NULL DEFAULT '',
		created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (stream, segment_name))`).Error)
	require.NoError(t, db.Exec("ALTER TABLE live_recording_segments ADD COLUMN IF NOT EXISTS cdn_offset bigint").Error)
	require.NoError(t, db.Exec("DELETE FROM live_recording_segments WHERE stream LIKE 'repotest-%'").Error)

	return db
}

func TestRecordingSegmentRoundTrip(t *testing.T) {
	repo := NewLiveRecordingSegmentRepository(recordingTestDB(t))
	next := time.Now().Add(time.Minute).UTC().Truncate(time.Microsecond)
	offset := int64(37)

	got, err := repo.Get("repotest-a", "x.mp4")
	require.NoError(t, err)
	require.Nil(t, got, "no row yet")

	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-a", Name: "x.mp4", Status: segmentcdn.StatusPending,
		Attempts: 2, NextAttemptAt: &next, LastError: "boom",
	}))
	got, err = repo.Get("repotest-a", "x.mp4")
	require.NoError(t, err)
	require.Equal(t, segmentcdn.StatusPending, got.Status)
	require.Equal(t, 2, got.Attempts)
	require.WithinDuration(t, next, *got.NextAttemptAt, time.Millisecond)
	require.Equal(t, "boom", got.LastError)
	require.Nil(t, got.CDNOffset)

	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-a", Name: "x.mp4", Status: segmentcdn.StatusUploaded,
		FileID: "file-1", CDNOffset: &offset, SizeBytes: 77, DurationMS: 10000,
	}))
	got, err = repo.Get("repotest-a", "x.mp4")
	require.NoError(t, err)
	require.Equal(t, segmentcdn.StatusUploaded, got.Status)
	require.Equal(t, "file-1", got.FileID)
	require.Equal(t, &offset, got.CDNOffset)
	require.EqualValues(t, 77, got.SizeBytes)
	require.Nil(t, got.NextAttemptAt, "a stored segment has nothing left to retry")
	require.Empty(t, got.LastError)
}

// A try that failed after another process stored the segment must not undo it.
func TestRecordingSegmentUploadedIsNeverMovedBack(t *testing.T) {
	repo := NewLiveRecordingSegmentRepository(recordingTestDB(t))
	offset := int64(55)
	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-b", Name: "y.mp4", Status: segmentcdn.StatusUploaded,
		FileID: "file-2", CDNOffset: &offset, SizeBytes: 5, DurationMS: 1000,
	}))

	next := time.Now().Add(time.Minute)
	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-b", Name: "y.mp4", Status: segmentcdn.StatusPending,
		Attempts: 1, NextAttemptAt: &next, LastError: "late failure",
	}))
	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-b", Name: "y.mp4", Status: segmentcdn.StatusFailed, Attempts: 8,
	}))

	got, err := repo.Get("repotest-b", "y.mp4")
	require.NoError(t, err)
	require.Equal(t, segmentcdn.StatusUploaded, got.Status)
	require.Equal(t, "file-2", got.FileID)
	require.EqualValues(t, 5, got.SizeBytes)
	require.Equal(t, &offset, got.CDNOffset)
}

func TestRecordingSegmentSavedTwiceConcurrentlyIsOneRow(t *testing.T) {
	db := recordingTestDB(t)
	repo := NewLiveRecordingSegmentRepository(db)

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, repo.Save(segmentcdn.Segment{
				Stream: "repotest-c", Name: "z.mp4", Status: segmentcdn.StatusUploaded, FileID: "f",
			}))
		}()
	}
	wg.Wait()

	var n int64
	require.NoError(t, db.Table("live_recording_segments").Where("stream = 'repotest-c'").Count(&n).Error)
	require.EqualValues(t, 1, n)
}

func TestNewLiveRecordingSegmentRepositoryWithoutADatabaseIsNil(t *testing.T) {
	require.Nil(t, NewLiveRecordingSegmentRepository(nil))
}

// consumed is a final state like uploaded: a late try for the same segment must not
// bring it back to pending, or the sweeper would upload the file again.
func TestRecordingSegmentConsumedIsNeverMovedBack(t *testing.T) {
	repo := NewLiveRecordingSegmentRepository(recordingTestDB(t))
	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-c", Name: "z.mp4", Status: segmentcdn.StatusConsumed,
	}))

	require.NoError(t, repo.Save(segmentcdn.Segment{
		Stream: "repotest-c", Name: "z.mp4", Status: segmentcdn.StatusPending, Attempts: 1,
	}))

	got, err := repo.Get("repotest-c", "z.mp4")
	require.NoError(t, err)
	require.Equal(t, segmentcdn.StatusConsumed, got.Status)
}
