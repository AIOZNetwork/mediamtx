package repository

import (
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/bluenviron/mediamtx/internal/models"
	"github.com/bluenviron/mediamtx/internal/segmentcdn"
)

// LiveRecordingSegmentRepository is segmentcdn's ledger on Postgres.
type LiveRecordingSegmentRepository struct {
	db *gorm.DB
}

// NewLiveRecordingSegmentRepository returns nil without a database: nothing is
// recorded then, and the caller does not start the CDN upload.
func NewLiveRecordingSegmentRepository(db *gorm.DB) *LiveRecordingSegmentRepository {
	if db == nil {
		return nil
	}

	return &LiveRecordingSegmentRepository{db: db}
}

var _ segmentcdn.Ledger = (*LiveRecordingSegmentRepository)(nil)

// Get returns the segment's row, or nil when there is none.
func (r *LiveRecordingSegmentRepository) Get(stream, name string) (*segmentcdn.Segment, error) {
	var row models.LiveRecordingSegment

	err := r.db.Where("stream = ? AND segment_name = ?", stream, name).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return &segmentcdn.Segment{
		Stream:        row.Stream,
		Name:          row.SegmentName,
		FileID:        row.FileID,
		CDNOffset:     row.CDNOffset,
		SizeBytes:     row.SizeBytes,
		DurationMS:    row.DurationMS,
		Status:        row.Status,
		Attempts:      row.Attempts,
		NextAttemptAt: row.NextAttemptAt,
		LastError:     row.LastError,
	}, nil
}

// Save upserts the segment on (stream, segment_name). An 'uploaded' or 'consumed'
// row is never moved back to another status: a late failed try of a segment another process
// already stored must not hide it.
func (r *LiveRecordingSegmentRepository) Save(seg segmentcdn.Segment) error {
	row := models.LiveRecordingSegment{
		Stream:        seg.Stream,
		SegmentName:   seg.Name,
		FileID:        seg.FileID,
		CDNOffset:     seg.CDNOffset,
		SizeBytes:     seg.SizeBytes,
		DurationMS:    seg.DurationMS,
		Status:        seg.Status,
		Attempts:      seg.Attempts,
		NextAttemptAt: seg.NextAttemptAt,
		LastError:     seg.LastError,
	}

	return r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "stream"}, {Name: "segment_name"}},
		DoUpdates: clause.Assignments(map[string]any{
			"file_id":         gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.file_id ELSE EXCLUDED.file_id END"),
			"cdn_offset":      gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.cdn_offset ELSE EXCLUDED.cdn_offset END"),
			"size_bytes":      gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.size_bytes ELSE EXCLUDED.size_bytes END"),
			"duration_ms":     gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.duration_ms ELSE EXCLUDED.duration_ms END"),
			"status":          gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.status ELSE EXCLUDED.status END"),
			"attempts":        gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN live_recording_segments.attempts ELSE EXCLUDED.attempts END"),
			"next_attempt_at": gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN NULL ELSE EXCLUDED.next_attempt_at END"),
			"last_error":      gorm.Expr("CASE WHEN live_recording_segments.status IN ('uploaded', 'consumed') THEN '' ELSE EXCLUDED.last_error END"),
			"updated_at":      gorm.Expr("now()"),
		}),
	}).Create(&row).Error
}
