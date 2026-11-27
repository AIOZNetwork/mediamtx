package hlss3uploader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	uplinksdk "gitlab.internal/aioz-depin/go-sdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultDePINRegion    = "global"
	depinUploadTimeout    = 2 * time.Minute
	depinDownloadTimeout  = 30 * time.Second
	GetLinkExpiry         = 24 * time.Hour
	linkCacheSafetyMargin = time.Minute
)

type cachedGoSdkLink struct {
	link      string
	expiresAt int64 // unix nanoseconds
}

// DePINStorageProvider implements StorageProvider, ReadableStorageProvider, and LinkStorageProvider
// using the aioz-depin/go-sdk to store HLS livestream segments on the DePIN network.
type DePINStorageProvider struct {
	client       *uplinksdk.Client
	linkEndpoint string

	// keyToUUID maps remoteKey -> go-sdk file UUID string.
	// Populated on UploadFile, consumed by GetObject and GetLink.
	keyToUUID sync.Map

	// linkCache memoizes minted download links by file UUID.
	linkCache sync.Map

	// contractID is the mandatory storage contract for this stream.
	// Created once per stream during initialization, shared across all segment uploads of the stream.
	contractID string

	// contractKey is the depinContractCache key of contractID.
	contractKey string

	// deleteFileFn replaces the SDK call in tests.
	deleteFileFn func(ctx context.Context, fileID string) error
}

// depinContracts caches one storage contract per stream key so a muxer
// restart or reconnect reuses it instead of creating a new contract. An entry
// is cleared only when the contract is deleted (remote cleanup).
type depinContracts struct {
	mu  sync.Mutex
	ids map[string]string
}

var depinContractCache = &depinContracts{ids: map[string]string{}}

func depinCacheKey(streamName string) string {
	return strings.Trim(streamName, "/")
}

// getOrCreate returns the cached contract for key or runs create (under the
// lock, so concurrent muxer starts cannot create two contracts).
func (c *depinContracts) getOrCreate(key string, create func() (string, error)) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id, ok := c.ids[key]; ok {
		return id, nil
	}
	id, err := create()
	if err != nil {
		return "", err
	}
	c.ids[key] = id
	return id, nil
}

func (c *depinContracts) clear(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.ids, key)
}

func (p *DePINStorageProvider) Name() string {
	return string(ProviderDePIN)
}

func (p *DePINStorageProvider) ContractID() string {
	return p.contractID
}

func (p *DePINStorageProvider) LinkEndpoint() string {
	return p.linkEndpoint
}

func (p *DePINStorageProvider) RegisterKeyUUID(key, uuidStr string) {
	if key != "" && uuidStr != "" {
		p.keyToUUID.Store(key, uuidStr)
	}
}

func (p *DePINStorageProvider) GetLink(ctx context.Context, key string) (string, error) {
	var fileUUIDStr string
	if val, ok := p.keyToUUID.Load(key); ok {
		fileUUIDStr = val.(string)
	} else {
		fileUUIDStr = key
	}

	fileID, err := uplinksdk.ParseUUID(fileUUIDStr)
	if err != nil {
		return "", fmt.Errorf("depin: get link: parse uuid for key %q: %w", key, err)
	}

	cacheKey := fileID.String()
	if cached, ok := p.linkCache.Load(cacheKey); ok {
		if c, ok := cached.(cachedGoSdkLink); ok &&
			time.Until(time.Unix(0, c.expiresAt)) > linkCacheSafetyMargin {
			return c.link, nil
		}
	}

	if ctx == nil {
		ctx = context.Background()
	}

	expiresAt := time.Now().Add(GetLinkExpiry)
	ticket, err := p.client.CreateDownloadTicketLocal(fileID, expiresAt)
	expiry := expiresAt
	if err != nil {
		var netErr error
		ticket, expiry, netErr = p.client.CreateDownloadTicket(ctx, fileID, expiresAt)
		if netErr != nil {
			return "", fmt.Errorf("depin: get link: %w", netErr)
		}
	}

	endpoint := strings.TrimRight(p.linkEndpoint, "/")
	if endpoint == "" {
		endpoint = "http://localhost:8080"
	}
	link := fmt.Sprintf("%s/download/%s?ticket=%s", endpoint, fileID.String(), ticket)

	p.linkCache.Store(cacheKey, cachedGoSdkLink{
		link:      link,
		expiresAt: expiry.UnixNano(),
	})

	return link, nil
}

func (p *DePINStorageProvider) UploadFile(ctx context.Context, localPath, remoteKey, contentType string) (string, error) {
	if p.contractID == "" {
		return "", fmt.Errorf("depin: upload rejected: contract ID is mandatory but is empty")
	}

	contractUUID, err := uplinksdk.ParseUUID(p.contractID)
	if err != nil {
		return "", fmt.Errorf("depin: upload rejected: invalid contract ID %q: %w", p.contractID, err)
	}

	data, err := os.ReadFile(localPath)
	if err != nil {
		return "", fmt.Errorf("depin: read %s: %w", localPath, err)
	}

	uploadParams := uplinksdk.UploadParams{
		ContractID:    contractUUID,
		Filename:      remoteKey,
		Size:          int64(len(data)),
		SystemHeaders: map[string]string{"Content-Type": contentType},
	}

	uploadCtx, cancel := context.WithTimeout(ctx, depinUploadTimeout)
	defer cancel()

	fileID, _, err := p.client.UploadFile(uploadCtx,
		bytes.NewReader(data),
		uploadParams,
	)
	if err != nil {
		return "", fmt.Errorf("depin: upload %s under contract %s: %w", remoteKey, p.contractID, err)
	}

	uuidStr := fileID.String()
	p.keyToUUID.Store(remoteKey, uuidStr)
	return uuidStr, nil
}

// WaitReady implements ReadinessWaiter; SDK UploadFile calls CommitFile synchronously so file is READY on return.
func (p *DePINStorageProvider) WaitReady(ctx context.Context, fileID string) error {
	return nil
}

var _ ReadinessWaiter = (*DePINStorageProvider)(nil)

func (p *DePINStorageProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, string, int64, error) {
	uuidStr, ok := p.keyToUUID.Load(key)
	if !ok {
		return nil, "", -1, fmt.Errorf("depin: unknown key %s", key)
	}

	fileUUID, err := uplinksdk.ParseUUID(uuidStr.(string))
	if err != nil {
		return nil, "", -1, fmt.Errorf("depin: parse uuid: %w", err)
	}

	pr, pw := io.Pipe()
	go func() {
		downloadCtx, cancel := context.WithTimeout(ctx, depinDownloadTimeout)
		defer cancel()
		err := p.client.DownloadFile(downloadCtx, fileUUID, pw)
		_ = pw.CloseWithError(err)
	}()

	contentType := contentTypeForRemoteKey(key)
	return pr, contentType, -1, nil
}

// DeleteFolder deletes the whole storage contract (prefix is not used: DePIN
// stores one contract per stream). A contract that is already gone counts as success.
func (p *DePINStorageProvider) DeleteFolder(ctx context.Context, prefix string) error {
	if p.contractID == "" {
		return nil
	}
	contractUUID, err := uplinksdk.ParseUUID(p.contractID)
	if err != nil {
		return fmt.Errorf("depin: parse contract id: %w", err)
	}
	_, err = p.client.DeleteContract(ctx, contractUUID, true)
	if err != nil && !isDePINNotFound(err) {
		return fmt.Errorf("depin: delete contract: %w", err)
	}
	depinContractCache.clear(p.contractKey)
	return nil
}

// DeleteFile deletes one file by the id UploadFile returned. A file that is
// already gone counts as deleted, so it is safe to run twice.
func (p *DePINStorageProvider) DeleteFile(ctx context.Context, fileID string) error {
	var err error

	switch {
	case p.deleteFileFn != nil:
		err = p.deleteFileFn(ctx, fileID)
	default:
		id, parseErr := uplinksdk.ParseUUID(fileID)
		if parseErr != nil {
			return fmt.Errorf("depin: delete rejected: invalid file ID %q: %w", fileID, parseErr)
		}

		if p.client == nil {
			return fmt.Errorf("depin: delete %s: no client", fileID)
		}

		err = p.client.DeleteFile(ctx, id)
	}

	if err != nil && !isDePINNotFound(err) {
		return fmt.Errorf("depin: delete file %s: %w", fileID, err)
	}

	p.keyToUUID.Range(func(key, value any) bool {
		if value == fileID {
			p.keyToUUID.Delete(key)
		}

		return true
	})

	return nil
}

func isDePINNotFound(err error) bool {
	if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "not found")
}

func (p *DePINStorageProvider) Close() error {
	if p.client != nil {
		return p.client.Close()
	}
	return nil
}

func newDePINClient(ctx context.Context, cfg StorageConfig) (*uplinksdk.Client, error) {
	identityDir := getResolvedValue(cfg.DePINIdentityDir, "")
	coordPeerURL := getResolvedValue(cfg.DePINCoordPeerURL, "")
	pieceKeyPath := getResolvedValue(cfg.DePINPieceKeyPath, "")

	if identityDir == "" || coordPeerURL == "" {
		return nil, fmt.Errorf("depin: identity_dir and coord_peer_url are required")
	}

	opts := []uplinksdk.ClientOption{
		uplinksdk.WithIdentityDir(identityDir),
		uplinksdk.WithCoordPeerURL(coordPeerURL),
		uplinksdk.WithLogger(slog.Default()),
	}
	if pieceKeyPath != "" {
		opts = append(opts, uplinksdk.WithPieceKey(pieceKeyPath))
	}

	client, err := uplinksdk.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("depin: init client: %w", err)
	}
	return client, nil
}

// newDePINDeleteProvider builds a provider that can only delete contractID. It
// never lists placements or creates a contract.
func newDePINDeleteProvider(ctx context.Context, cfg StorageConfig, contractID string) (StorageProvider, error) {
	client, err := newDePINClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &DePINStorageProvider{
		client:      client,
		contractID:  contractID,
		contractKey: depinCacheKey(cfg.StreamName),
	}, nil
}

// remoteFolderPrefixFor is the remote prefix of a stream, the same value the
// uploader uses as its folder prefix and cleanup row key.
func remoteFolderPrefixFor(prefix, streamName string) string {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		prefix = defaultStoragePrefix
	}
	return path.Join(prefix, strings.Trim(streamName, "/"))
}

func init() {
	RegisterProvider(ProviderDePIN, func(ctx context.Context, cfg StorageConfig) (StorageProvider, error) {
		linkEndpoint := getResolvedValue(cfg.DePINLinkEndpoint, "")

		client, err := newDePINClient(ctx, cfg)
		if err != nil {
			return nil, err
		}

		region := defaultDePINRegion
		if strings.TrimSpace(cfg.Region) != "" {
			region = strings.TrimSpace(cfg.Region)
		}

		cacheKey := depinCacheKey(cfg.StreamName)
		repo := defaultCleanupRepository()
		contractID, err := depinContractCache.getOrCreate(cacheKey, func() (string, error) {
			// A contract persisted before a restart is reused, never recreated.
			if repo != nil && cacheKey != "" {
				if id, err := repo.GetContract(string(ProviderDePIN), cacheKey); err != nil {
					slog.Warn("depin: load persisted contract failed", slog.Any("err", err))
				} else if id != "" {
					return id, nil
				}
			}

			placements, err := client.ListPlacements(ctx)
			if err != nil {
				return "", fmt.Errorf("list placements: %w", err)
			}
			if len(placements) == 0 {
				return "", fmt.Errorf("coordinator returned no placements")
			}
			chosenPlacement := placements[0].PlacementId
			tags := map[string]string{
				"service": "mediamtx-hls",
				"type":    "livestream",
			}
			if cfg.StreamName != "" {
				tags["stream_name"] = cfg.StreamName
			} else {
				tags["role"] = "dvr"
			}

			// Ensure client identity is registered with the coordinator if not already present
			if _, err := client.GetAccount(ctx); err != nil {
				email := fmt.Sprintf("mediamtx+%s@aioz.network", client.Identity().ID.String())
				_, _ = client.RegisterAccount(ctx, email)
			}

			cID, err := client.CreateContractWithPlacement(ctx, region, chosenPlacement, tags)
			if err != nil {
				return "", fmt.Errorf("create contract (placement %d): %w", chosenPlacement, err)
			}
			id := cID.String()
			// Persist right away: a crash before the uploader starts must not orphan it.
			if repo != nil && cacheKey != "" {
				if err := repo.UpsertActive(string(ProviderDePIN), cacheKey,
					remoteFolderPrefixFor(cfg.Prefix, cfg.StreamName), id); err != nil {
					slog.Warn("depin: persist contract failed", slog.Any("err", err))
				}
			}
			return id, nil
		})
		if err != nil {
			_ = client.Close()
			return nil, fmt.Errorf("depin: contract for stream %q: %w", cfg.StreamName, err)
		}

		return &DePINStorageProvider{
			client:       client,
			linkEndpoint: linkEndpoint,
			contractID:   contractID,
			contractKey:  cacheKey,
		}, nil
	})
}
