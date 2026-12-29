package llm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type LocalClient struct {
	endpoint   string
	model      string
	maxBytes   int64
	httpClient *http.Client
}

func NewLocalClient(endpoint, model string, timeout time.Duration, maxResponseBytes int64) *LocalClient {
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	if maxResponseBytes <= 0 {
		maxResponseBytes = 4 * 1024 * 1024
	}
	return &LocalClient{
		endpoint: strings.TrimRight(strings.TrimSpace(endpoint), "/"),
		model:    strings.TrimSpace(model),
		maxBytes: maxResponseBytes,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

type chatCompletionRequest struct {
	Model          string              `json:"model"`
	Messages       []chatMessage       `json:"messages"`
	Temperature    float64             `json:"temperature"`
	ResponseFormat *chatResponseFormat `json:"response_format,omitempty"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatResponseFormat struct {
	Type string `json:"type"`
}

type chatCompletionResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

func (c *LocalClient) GenerateStructuredOutput(ctx context.Context, req StructuredRequest) (StructuredResponse, error) {
	start := time.Now()
	payload := chatCompletionRequest{
		Model: c.model,
		Messages: []chatMessage{
			{Role: "system", Content: req.SystemPrompt},
			{Role: "user", Content: req.UserPrompt},
		},
		Temperature:    0,
		ResponseFormat: &chatResponseFormat{Type: "json_object"},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return StructuredResponse{}, fmt.Errorf("marshal llm request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return StructuredResponse{}, fmt.Errorf("create llm http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return StructuredResponse{}, fmt.Errorf("call local llm endpoint: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return StructuredResponse{}, fmt.Errorf("local llm returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		return StructuredResponse{}, fmt.Errorf("read llm response: %w", err)
	}
	if int64(len(rawBody)) > c.maxBytes {
		return StructuredResponse{}, fmt.Errorf("llm response exceeded %d bytes", c.maxBytes)
	}

	var parsedResp chatCompletionResponse
	if err := json.Unmarshal(rawBody, &parsedResp); err != nil {
		return StructuredResponse{}, fmt.Errorf("decode llm envelope: %w", err)
	}
	if len(parsedResp.Choices) == 0 {
		return StructuredResponse{}, fmt.Errorf("llm returned no choices")
	}

	rawJSON := strings.TrimSpace(parsedResp.Choices[0].Message.Content)
	var obj map[string]any
	if err := json.Unmarshal([]byte(rawJSON), &obj); err != nil {
		return StructuredResponse{}, fmt.Errorf("llm content is not valid json object: %w", err)
	}

	sum := sha256.Sum256([]byte(rawJSON))
	modelName := parsedResp.Model
	if modelName == "" {
		modelName = c.model
	}

	return StructuredResponse{
		Provider:      "local",
		Model:         c.model,
		ModelVersion:  modelName,
		PromptVersion: req.PromptVersion,
		SchemaVersion: req.SchemaVersion,
		RawJSON:       rawJSON,
		Parsed:        obj,
		Usage: TokenUsage{
			PromptTokens:     parsedResp.Usage.PromptTokens,
			CompletionTokens: parsedResp.Usage.CompletionTokens,
			TotalTokens:      parsedResp.Usage.TotalTokens,
		},
		Duration:     time.Since(start),
		OutputSHA256: hex.EncodeToString(sum[:]),
	}, nil
}
