package poneglyph

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type ProcessingInputResponse struct {
	DocumentID       string    `json:"documentId"`
	OriginalFilename string    `json:"originalFilename"`
	ContentType      string    `json:"contentType"`
	FileSize         int64     `json:"fileSize"`
	SHA256           string    `json:"sha256"`
	PageCount        *int      `json:"pageCount,omitempty"`
	DownloadURL      string    `json:"downloadUrl"`
	ExpiresAt        time.Time `json:"expiresAt"`
	CurrentJobID     string    `json:"currentJobId,omitempty"`
	DispatchVersion  int64     `json:"dispatchVersion,omitempty"`
}

type JobControlState struct {
	JobID           string `json:"jobId"`
	Status          string `json:"status"`
	DispatchVersion int64  `json:"dispatchVersion"`
	CancelRequested bool   `json:"cancelRequested"`
	LeaseValid      bool   `json:"leaseValid"`
}

type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
	maxRetries int
}

func NewClient(baseURL, token string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}

	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		token:   strings.TrimSpace(token),
		httpClient: &http.Client{
			Timeout: timeout,
		},
		maxRetries: 2,
	}
}

func (c *Client) GetProcessingInput(
	ctx context.Context,
	documentID string,
	jobID string,
	dispatchVersion int64,
) (*ProcessingInputResponse, error) {
	u, err := url.Parse(
		fmt.Sprintf(
			"%s/internal/v1/documents/%s/processing-input",
			c.baseURL,
			url.PathEscape(documentID),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("build processing-input url: %w", err)
	}

	q := u.Query()
	if jobID != "" {
		q.Set("jobId", jobID)
	}
	if dispatchVersion > 0 {
		q.Set("dispatchVersion", fmt.Sprintf("%d", dispatchVersion))
	}
	u.RawQuery = q.Encode()

	var resp ProcessingInputResponse
	if err := c.doJSON(ctx, http.MethodGet, u.String(), &resp); err != nil {
		return nil, err
	}

	return &resp, nil
}

func (c *Client) GetJobControl(
	ctx context.Context,
	jobID string,
) (*JobControlState, error) {
	endpoint := fmt.Sprintf(
		"%s/internal/v1/processing-jobs/%s/control",
		c.baseURL,
		url.PathEscape(jobID),
	)

	var state JobControlState
	if err := c.doJSON(ctx, http.MethodGet, endpoint, &state); err != nil {
		return nil, err
	}

	return &state, nil
}

func (c *Client) doJSON(
	ctx context.Context,
	method string,
	endpoint string,
	out any,
) error {
	var lastErr error

	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
		if err != nil {
			return fmt.Errorf("create request: %w", err)
		}

		if c.token != "" {
			req.Header.Set("X-Worker-Token", c.token)
		}
		req.Header.Set("Accept", "application/json")

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err

			if attempt < c.maxRetries && ctx.Err() == nil {
				if err := waitRetry(
					ctx,
					time.Duration(attempt+1)*150*time.Millisecond,
				); err != nil {
					return fmt.Errorf(
						"poneglyph request cancelled during retry backoff: %w",
						err,
					)
				}
				continue
			}

			return fmt.Errorf("poneglyph request failed: %w", lastErr)
		}

		var decodeErr error
		retry := false

		func() {
			defer resp.Body.Close()

			if resp.StatusCode >= 500 && attempt < c.maxRetries {
				lastErr = fmt.Errorf(
					"poneglyph transient status %d",
					resp.StatusCode,
				)
				retry = true
				return
			}

			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				decodeErr = fmt.Errorf(
					"poneglyph unexpected status %d",
					resp.StatusCode,
				)
				return
			}

			decodeErr = json.NewDecoder(resp.Body).Decode(out)
		}()

		if retry {
			if err := waitRetry(
				ctx,
				time.Duration(attempt+1)*150*time.Millisecond,
			); err != nil {
				return fmt.Errorf(
					"poneglyph request cancelled during retry backoff: %w",
					err,
				)
			}
			continue
		}

		return decodeErr
	}

	return lastErr
}

func waitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
