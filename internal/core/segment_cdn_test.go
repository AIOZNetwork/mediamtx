package core

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bluenviron/mediamtx/internal/conf"
	"github.com/bluenviron/mediamtx/internal/database"
)

// A setting that cannot work must never cost a recording: with the switch on and
// no database, the segments are written to disk as they always were.
func TestSegmentCDNOnWithoutADatabaseStillRecords(t *testing.T) {
	require.Nil(t, database.DB, "this test is for an instance with no database")

	dir := t.TempDir()
	recDir := filepath.Join(dir, "mystream")

	p, ok := newInstance(t,
		"record: yes\n"+
			"recordSegmentCDN: yes\n"+
			"recordPath: "+filepath.Join(dir, "%path/%Y-%m-%d_%H-%M-%S-%f")+"\n"+
			"paths:\n"+
			"  mystream:\n")
	require.True(t, ok)
	defer p.Close()

	require.Nil(t, p.segmentCDN, "no database, so nothing is started")

	_, write := publishH264(t, "mystream", 90000)
	for range 4 {
		require.NoError(t, write())
	}

	require.Eventually(t, func() bool {
		files, err := os.ReadDir(recDir)

		return err == nil && len(files) >= 1
	}, 10*time.Second, 100*time.Millisecond, "the recording must still be written")
}

func TestSegmentCDNOffByDefaultStartsNothing(t *testing.T) {
	p, ok := newInstance(t, "record: yes\n")
	require.True(t, ok)
	defer p.Close()

	require.Nil(t, p.segmentCDN)
}

// The path holds the writer, so a change that rebuilds it must rebuild the path
// manager as well, or the paths keep calling a closed writer.
func TestSegmentCDNChanged(t *testing.T) {
	base := &conf.Conf{}
	base.PathDefaults.RecordPath = "./recordings/%path/%s"

	same := *base
	require.False(t, segmentCDNChanged(base, &same))

	for name, mutate := range map[string]func(c *conf.Conf){
		"switch":   func(c *conf.Conf) { c.RecordSegmentCDN = true },
		"provider": func(c *conf.Conf) { c.StorageProvider = "depin" },
		"identity": func(c *conf.Conf) { c.DePINIdentityDir = "/x" },
		"peer":     func(c *conf.Conf) { c.DePINCoordPeerURL = "x:1" },
		"key":      func(c *conf.Conf) { c.DePINPieceKeyPath = "/k" },
		"path":     func(c *conf.Conf) { c.PathDefaults.RecordPath = "/other/%path/%s" },
	} {
		changed := *base
		mutate(&changed)
		require.True(t, segmentCDNChanged(base, &changed), name)
	}
}

// The provider is built from the same settings the HLS uploader's is. A setting
// left out here (the CDN endpoint, the S3 keys) reaches a provider that needs it
// as an empty string, and it refuses to start, which leaves the recordings on disk
// with a log line nobody reads until the day they are missed.
func TestSegmentCDNStorageConfigCarriesEverySetting(t *testing.T) {
	c := &conf.Conf{
		StorageProvider:    "p",
		S3Prefix:           "prefix",
		S3Endpoint:         "s3-endpoint",
		S3Bucket:           "bucket",
		S3Region:           "region",
		S3AccessKeyID:      "key",
		S3SecretAccessKey:  "secret",
		DePINIdentityDir:   "identity",
		DePINCoordPeerURL:  "peer",
		DePINPieceKeyPath:  "piece",
		DePINLinkEndpoint:  "link",
		CDNEndpoint:        "cdn-endpoint",
		CDNHubURL:          "hub",
		CDNBusinessAddress: "0xabc",
	}

	got := segmentStorageConfig(c)

	require.Equal(t, "p", got.Provider)
	require.Equal(t, "prefix", got.Prefix)
	require.Equal(t, "s3-endpoint", got.Endpoint)
	require.Equal(t, "bucket", got.Bucket)
	require.Equal(t, "region", got.Region)
	require.Equal(t, "key", got.AccessKeyID)
	require.Equal(t, "secret", got.SecretAccessKey)
	require.Equal(t, "identity", got.DePINIdentityDir)
	require.Equal(t, "peer", got.DePINCoordPeerURL)
	require.Equal(t, "piece", got.DePINPieceKeyPath)
	require.Equal(t, "link", got.DePINLinkEndpoint)
	require.Equal(t, "cdn-endpoint", got.CDNEndpoint)
	require.Equal(t, "hub", got.CDNHubURL)
	require.Equal(t, "0xabc", got.CDNBusinessAddress)
}
