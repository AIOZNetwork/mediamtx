package models

import "time"

// LiveRecordingSegment is one recorded segment sent to the CDN. A segment is on
// the CDN if and only if its Status is "uploaded". It is the ledger the API's
// assembly worker reads when the broadcast ends.
type LiveRecordingSegment struct {
	Stream        string     `gorm:"column:stream;primaryKey"`
	SegmentName   string     `gorm:"column:segment_name;primaryKey"`
	FileID        string     `gorm:"column:file_id"`
	CDNOffset     *int64     `gorm:"column:cdn_offset"`
	SizeBytes     int64      `gorm:"column:size_bytes"`
	DurationMS    int64      `gorm:"column:duration_ms"`
	Status        string     `gorm:"column:status"`
	Attempts      int        `gorm:"column:attempts"`
	NextAttemptAt *time.Time `gorm:"column:next_attempt_at"`
	LastError     string     `gorm:"column:last_error"`
	CreatedAt     time.Time  `gorm:"column:created_at"`
	UpdatedAt     time.Time  `gorm:"column:updated_at"`
}

func (LiveRecordingSegment) TableName() string {
	return "live_recording_segments"
}
