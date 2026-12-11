//go:build e2e

package hlss3uploader

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"
)

// e2eProvider stores files on the fake CDN of the end-to-end docker stack, over
// the legacy CDN's HTTP protocol. It exists so a live recording can be pushed
// through the whole CDN-first flow without the DePIN SDK. It can delete one file,
// which is what recordSegmentCDN needs. Built only with -tags e2e.
type e2eProvider struct {
	endpoint string
	client   *http.Client
}

func (p *e2eProvider) Name() string { return "e2e" }

func (p *e2eProvider) UploadFile(ctx context.Context, localPath, remoteKey, _ string) (string, error) {
	f, err := os.Open(localPath)
	if err != nil {
		return "", fmt.Errorf("e2e: open %s: %w", localPath, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("%s/uploadRaw?name=%s", p.endpoint, url.QueryEscape(path.Base(remoteKey))), f)
	if err != nil {
		return "", err
	}

	req.ContentLength = info.Size()

	resp, err := p.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("e2e: upload %s: %w", remoteKey, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("e2e: upload %s: http %d", remoteKey, resp.StatusCode)
	}

	var out struct {
		FileID string `json:"fileId"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.FileID == "" {
		return "", fmt.Errorf("e2e: upload %s: bad answer: %v", remoteKey, err)
	}

	return out.FileID, nil
}

// uploadRaw stores the bytes as a standalone object in cdn-local.
func (p *e2eProvider) UploadFileWithOffset(ctx context.Context, localPath, remoteKey, contentType string) (string, *int64, error) {
	id, err := p.UploadFile(ctx, localPath, remoteKey, contentType)
	if err != nil {
		return "", nil, err
	}
	var offset int64
	return id, &offset, nil
}

func (p *e2eProvider) DeleteFile(ctx context.Context, fileID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
		fmt.Sprintf("%s/endFileRecord?file_record_id=%s", p.endpoint, url.QueryEscape(fileID)), nil)
	if err != nil {
		return err
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("e2e: delete %s: http %d", fileID, resp.StatusCode)
	}

	return nil
}

func (p *e2eProvider) DeleteFolder(context.Context, string) error { return nil }
func (p *e2eProvider) Close() error                               { return nil }

func init() {
	RegisterProvider("e2e", func(_ context.Context, cfg StorageConfig) (StorageProvider, error) {
		endpoint := strings.TrimRight(getResolvedValue(cfg.CDNEndpoint, "MTX_CDNENDPOINT", ""), "/")
		if endpoint == "" {
			return nil, fmt.Errorf("e2e: cdnEndpoint is required")
		}

		return &e2eProvider{endpoint: endpoint, client: &http.Client{Timeout: 2 * time.Minute}}, nil
	})
}
