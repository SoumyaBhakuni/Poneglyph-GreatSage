package poneglyph

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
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
	DispatchVersion  int64     `json:"dispatchVersion"`
}

type JobControlState struct {
	JobID           string `json:"jobId"`
	Status          string `json:"status"`
	DispatchVersion int64  `json:"dispatchVersion"`
	CancelRequested bool   `json:"cancelRequested"`
	LeaseValid      bool   `json:"leaseValid"`
}

type StartJobResponse struct {
	LeaseToken string `json:"leaseToken"`
}

type LifecycleResponse struct {
	Message       string     `json:"message"`
	Status        string     `json:"status"`
	NextAttemptAt *time.Time `json:"nextAttemptAt,omitempty"`
}

type leaseContextKey struct{}

type LeaseIdentity struct {
	WorkerID   string
	LeaseToken string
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

// WithLease attaches the current worker lease to a context. The client uses
// this identity for the processing-input request headers.
func WithLease(ctx context.Context, workerID, leaseToken string) context.Context {
	return context.WithValue(ctx, leaseContextKey{}, LeaseIdentity{
		WorkerID:   strings.TrimSpace(workerID),
		LeaseToken: strings.TrimSpace(leaseToken),
	})
}

func (c *Client) GetProcessingInput(
	ctx context.Context,
	documentID string,
	jobID string,
	dispatchVersion int64,
) (*ProcessingInputResponse, error) {
	u, err := url.Parse(fmt.Sprintf(
		"%s/internal/v1/documents/%s/processing-input",
		c.baseURL,
		url.PathEscape(documentID),
	))
	if err != nil {
		return nil, fmt.Errorf("build processing-input url: %w", err)
	}

	q := u.Query()
	q.Set("jobId", jobID)
	q.Set("dispatchVersion", strconv.FormatInt(dispatchVersion, 10))
	u.RawQuery = q.Encode()

	identity, ok := ctx.Value(leaseContextKey{}).(LeaseIdentity)
	if !ok || identity.WorkerID == "" || identity.LeaseToken == "" {
		return nil, fmt.Errorf("processing-input request has no active worker lease")
	}

	var response ProcessingInputResponse
	if err := c.doJSON(
		ctx,
		http.MethodGet,
		u.String(),
		nil,
		&response,
		identity,
	); err != nil {
		return nil, err
	}

	if response.DocumentID != documentID ||
		response.CurrentJobID != jobID ||
		response.DispatchVersion != dispatchVersion {
		return nil, fmt.Errorf("Poneglyph returned processing input for a different job dispatch")
	}

	return &response, nil
}

func (c *Client) Start(
	ctx context.Context,
	jobID string,
	workerID string,
	dispatchVersion int64,
) (string, error) {
	body := map[string]any{
		"worker":          workerID,
		"dispatchVersion": dispatchVersion,
	}

	var response StartJobResponse
	endpoint := c.jobEndpoint(jobID, "start")
	if err := c.doJSON(ctx, http.MethodPost, endpoint, body, &response, LeaseIdentity{}); err != nil {
		return "", err
	}
	if strings.TrimSpace(response.LeaseToken) == "" {
		return "", fmt.Errorf("Poneglyph start response did not contain a lease token")
	}
	return response.LeaseToken, nil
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
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &state, LeaseIdentity{}); err != nil {
		return nil, err
	}
	return &state, nil
}

func (c *Client) Heartbeat(
	ctx context.Context,
	jobID string,
	workerID string,
	leaseToken string,
) error {
	body := map[string]any{
		"worker":     workerID,
		"leaseToken": leaseToken,
	}
	return c.doJSON(
		ctx,
		http.MethodPost,
		c.jobEndpoint(jobID, "heartbeat"),
		body,
		&struct{}{},
		LeaseIdentity{WorkerID: workerID, LeaseToken: leaseToken},
	)
}

func (c *Client) Complete(
	ctx context.Context,
	jobID string,
	workerID string,
	leaseToken string,
) error {
	body := map[string]any{
		"worker":     workerID,
		"leaseToken": leaseToken,
	}
	return c.doJSON(
		ctx,
		http.MethodPost,
		c.jobEndpoint(jobID, "complete"),
		body,
		&LifecycleResponse{},
		LeaseIdentity{WorkerID: workerID, LeaseToken: leaseToken},
	)
}

func (c *Client) Fail(
	ctx context.Context,
	jobID string,
	workerID string,
	leaseToken string,
	errorCode string,
	errorMessage string,
) (*LifecycleResponse, error) {
	body := map[string]any{
		"worker":       workerID,
		"leaseToken":   leaseToken,
		"errorCode":    errorCode,
		"errorMessage": errorMessage,
	}

	var response LifecycleResponse
	err := c.doJSON(
		ctx,
		http.MethodPost,
		c.jobEndpoint(jobID, "fail"),
		body,
		&response,
		LeaseIdentity{WorkerID: workerID, LeaseToken: leaseToken},
	)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) jobEndpoint(jobID, action string) string {
	return fmt.Sprintf(
		"%s/internal/v1/processing-jobs/%s/%s",
		c.baseURL,
		url.PathEscape(jobID),
		action,
	)
}

func (c *Client) doJSON(
	ctx context.Context,
	method string,
	endpoint string,
	body any,
	out any,
	lease LeaseIdentity,
) error {
	var encodedBody []byte
	var err error

	if body != nil {
		encodedBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode Poneglyph request: %w", err)
		}
	}

	var lastErr error

	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		var requestBody io.Reader
		if encodedBody != nil {
			requestBody = bytes.NewReader(encodedBody)
		}

		req, err := http.NewRequestWithContext(
			ctx,
			method,
			endpoint,
			requestBody,
		)
		if err != nil {
			return fmt.Errorf("create Poneglyph request: %w", err)
		}

		req.Header.Set("Accept", "application/json")
		if encodedBody != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if c.token != "" {
			req.Header.Set("X-Worker-Token", c.token)
		}
		if lease.WorkerID != "" {
			req.Header.Set("X-Worker-ID", lease.WorkerID)
			req.Header.Set("X-Job-Lease-Token", lease.LeaseToken)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("Poneglyph request failed: %w", err)
			if attempt < c.maxRetries && ctx.Err() == nil {
				if err := waitRetry(
					ctx,
					time.Duration(attempt+1)*200*time.Millisecond,
				); err != nil {
					return err
				}
				continue
			}
			return lastErr
		}

		responseBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
		_ = resp.Body.Close()

		if readErr != nil {
			return fmt.Errorf("read Poneglyph response: %w", readErr)
		}

		if resp.StatusCode >= 500 && attempt < c.maxRetries {
			lastErr = fmt.Errorf("Poneglyph transient HTTP status %d", resp.StatusCode)
			if err := waitRetry(
				ctx,
				time.Duration(attempt+1)*200*time.Millisecond,
			); err != nil {
				return err
			}
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf(
				"Poneglyph returned HTTP %d: %s",
				resp.StatusCode,
				strings.TrimSpace(string(responseBytes)),
			)
		}

		if out == nil || len(responseBytes) == 0 {
			return nil
		}
		if err := json.Unmarshal(responseBytes, out); err != nil {
			return fmt.Errorf("decode Poneglyph response: %w", err)
		}
		return nil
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
