// Package segmentcdn sends the segments the recorder writes to the CDN as they
// are closed, and keeps a row for each in the live_recording_segments table.
//
// The row is the ledger the API reads when the broadcast ends: a segment is on
// the CDN if and only if it has an uploaded row. The bytes go first and the row
// second, so a row never points at a missing file; the price is that a row that
// cannot be written leaves a file nobody knows about, which Record deletes.
//
// Two things send a segment: the recorder's segment-complete callback (fast
// path), and a sweeper that walks the recordings directory for segments with no
// uploaded row (the retry, since the callback fires once).
package segmentcdn

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// Segment states.
const (
	StatusPending  = "pending"  // not stored yet, will be tried again
	StatusUploaded = "uploaded" // on the CDN, FileID says where
	StatusFailed   = "failed"   // out of tries, the local file is kept
	// StatusConsumed: the API joined the recording, handed it on and deleted the CDN
	// file. The row stays because the local file is still on this disk and a file
	// with no row looks like a segment never uploaded.
	StatusConsumed = "consumed"
)

// Segment is one row of live_recording_segments.
type Segment struct {
	Stream        string
	Name          string
	FileID        string
	CDNOffset     *int64
	SizeBytes     int64
	DurationMS    int64
	Status        string
	Attempts      int
	NextAttemptAt *time.Time
	LastError     string
}

// Ledger stores segments. Save is an upsert on (Stream, Name), so recording the
// same segment twice is one row.
type Ledger interface {
	Get(stream, name string) (*Segment, error)
	Save(Segment) error
}

// Uploader is the storage a segment goes to.
type Uploader interface {
	UploadFile(ctx context.Context, localPath, remoteKey, contentType string) (string, error)
	DeleteFile(ctx context.Context, fileID string) error
}

// OffsetUploader reports an offset only when the storage provider knows it.
type OffsetUploader interface {
	UploadFileWithOffset(ctx context.Context, localPath, remoteKey, contentType string) (string, *int64, error)
}

// UploaderFor returns the uploader for a stream. A provider with one contract
// per stream builds a new one for each key, hence the argument.
type UploaderFor func(ctx context.Context, stream string) (Uploader, error)

// contentType is what a recorded fMP4 segment is stored as.
const contentType = "video/mp4"

// Writer uploads a segment and records it.
type Writer struct {
	Uploader UploaderFor
	Ledger   Ledger
	// SaveWait is the wait between the tries of a ledger write (a second if 0).
	SaveWait time.Duration

	largest atomic.Int64
}

// saveTries is how many times a ledger write is tried before the file that has
// no row is deleted. A short database blip should cost a retry, not an upload.
const saveTries = 3

func (w *Writer) saveWait() time.Duration {
	if w.SaveWait > 0 {
		return w.SaveWait
	}

	return time.Second
}

// saveWithRetry writes the row, trying up to saveTries times.
func (w *Writer) saveWithRetry(ctx context.Context, seg Segment) error {
	var err error

	for try := 1; try <= saveTries; try++ {
		if err = w.Ledger.Save(seg); err == nil {
			return nil
		}

		if try == saveTries {
			break
		}

		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(w.saveWait()):
		}
	}

	return err
}

// LargestSegment is the size in bytes of the biggest segment uploaded so far.
// The provider reads a file whole into memory to send it, so this is how much
// memory one upload costs.
func (w *Writer) LargestSegment() int64 { return w.largest.Load() }

func segmentName(segmentPath string) string { return filepath.Base(segmentPath) }

// Record stores one finished segment and its row. Called twice for the same
// segment it does nothing the second time.
func (w *Writer) Record(
	ctx context.Context,
	stream, segmentPath string,
	duration time.Duration,
) error {
	name := segmentName(segmentPath)

	if existing, err := w.Ledger.Get(stream, name); err != nil {
		return fmt.Errorf("read the ledger: %w", err)
	} else if existing != nil && (existing.Status == StatusUploaded || existing.Status == StatusConsumed) {
		return nil
	}

	info, err := os.Stat(segmentPath)
	if err != nil {
		return err
	}

	uploader, err := w.Uploader(ctx, stream)
	if err != nil {
		return fmt.Errorf("open the uploader: %w", err)
	}

	var fileID string
	var offset *int64
	if withOffset, ok := uploader.(OffsetUploader); ok {
		fileID, offset, err = withOffset.UploadFileWithOffset(ctx, segmentPath, path.Join(stream, name), contentType)
	} else {
		fileID, err = uploader.UploadFile(ctx, segmentPath, path.Join(stream, name), contentType)
	}
	if err != nil {
		return fmt.Errorf("upload %s: %w", name, err)
	}

	for {
		largest := w.largest.Load()
		if info.Size() <= largest || w.largest.CompareAndSwap(largest, info.Size()) {
			break
		}
	}

	seg := Segment{
		Stream:     stream,
		Name:       name,
		FileID:     fileID,
		CDNOffset:  offset,
		SizeBytes:  info.Size(),
		DurationMS: duration.Milliseconds(),
		Status:     StatusUploaded,
	}

	if err := w.saveWithRetry(ctx, seg); err != nil {
		// Three tries failed. The file has no row, so nothing would ever delete it but this.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		if delErr := uploader.DeleteFile(cleanup, fileID); delErr != nil {
			slog.Error("segmentcdn: delete a file that has no row failed",
				slog.String("file_id", fileID), slog.Any("error", delErr))
		}

		return fmt.Errorf("write the ledger row of %s: %w", name, err)
	}

	return nil
}

// backoff is how long a segment is left alone after its nth failed try (1-based):
// 30 s, 1 min, then 2 min. These are proposals, not measurements.
func backoff(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 30 * time.Second
	case attempt == 2:
		return time.Minute
	default:
		return 2 * time.Minute
	}
}

// DefaultMaxAttempts is how many times a segment is tried before it is given up.
const DefaultMaxAttempts = 8

// Sweeper finds segments on disk that are not uploaded yet and sends them.
type Sweeper struct {
	Writer *Writer
	// Root is the recordings directory: Root/<stream>/<segment>.mp4.
	Root string
	// Quiet is how long a file must have been left alone to count as closed.
	Quiet time.Duration
	// MaxAttempts is how many tries a segment gets (DefaultMaxAttempts if 0).
	MaxAttempts int
	// Now is the clock (time.Now if nil).
	Now func() time.Time
}

func (s *Sweeper) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}

	return time.Now()
}

func (s *Sweeper) maxAttempts() int {
	if s.MaxAttempts > 0 {
		return s.MaxAttempts
	}

	return DefaultMaxAttempts
}

// SweepOnce makes one pass over the recordings directory.
func (s *Sweeper) SweepOnce(ctx context.Context) error {
	return filepath.WalkDir(s.Root, func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}

			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if entry.IsDir() || !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != ".mp4" {
			return nil
		}

		info, err := entry.Info()
		if err != nil || info.Size() == 0 {
			return nil
		}

		if s.now().Sub(info.ModTime()) < s.Quiet {
			return nil
		}

		stream := streamOf(s.Root, p)
		s.trySegment(ctx, stream, p, info.Size())

		return nil
	})
}

// streamOf is the stream a segment belongs to: its folder under root, slashes
// kept, since the recordPath's %path can contain them.
func streamOf(root, segmentPath string) string {
	rel, err := filepath.Rel(root, filepath.Dir(segmentPath))
	if err != nil || rel == "." {
		return ""
	}

	return filepath.ToSlash(rel)
}

func (s *Sweeper) trySegment(ctx context.Context, stream, segmentPath string, _ int64) {
	name := segmentName(segmentPath)

	row, err := s.Writer.Ledger.Get(stream, name)
	if err != nil {
		slog.Warn("segmentcdn: read the ledger failed", slog.Any("error", err))

		return
	}

	if row != nil {
		if row.Status == StatusUploaded || row.Status == StatusFailed || row.Status == StatusConsumed {
			return
		}

		if row.NextAttemptAt != nil && s.now().Before(*row.NextAttemptAt) {
			return
		}
	}

	attempts := 0
	if row != nil {
		attempts = row.Attempts
	}

	// The duration is unknown to a sweep (the recorder said it once, to the
	// callback). Zero is stored and the API takes the duration from the file.
	if err := s.Writer.Record(ctx, stream, segmentPath, 0); err == nil {
		return
	} else {
		s.recordFailure(stream, name, attempts+1, err)
	}
}

func (s *Sweeper) recordFailure(stream, name string, attempts int, cause error) {
	seg := Segment{
		Stream:    stream,
		Name:      name,
		Attempts:  attempts,
		LastError: truncate(cause.Error(), 500),
	}

	if attempts >= s.maxAttempts() {
		seg.Status = StatusFailed
		slog.Error("segmentcdn: a segment could not be uploaded and is given up; "+
			"its local file is kept",
			slog.String("stream", stream), slog.String("segment", name),
			slog.Int("attempts", attempts), slog.Any("error", cause))
	} else {
		seg.Status = StatusPending
		next := s.now().Add(backoff(attempts))
		seg.NextAttemptAt = &next
	}

	if err := s.Writer.Ledger.Save(seg); err != nil {
		slog.Warn("segmentcdn: save a failed try failed", slog.Any("error", err))
	}
}

func truncate(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}

	return s[:n]
}
