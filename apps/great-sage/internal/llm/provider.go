package llm

import (
	"context"
	"time"
)

type StructuredRequest struct {
	DocumentType  string         `json:"documentType"`
	SchemaVersion string         `json:"schemaVersion"`
	PromptVersion string         `json:"promptVersion"`
	SystemPrompt  string         `json:"systemPrompt"`
	UserPrompt    string         `json:"userPrompt"`
	JSONSchema    map[string]any `json:"jsonSchema,omitempty"`
	AllowCloudAI  bool           `json:"allowCloudAi"`
}

type TokenUsage struct {
	PromptTokens     int `json:"promptTokens,omitempty"`
	CompletionTokens int `json:"completionTokens,omitempty"`
	TotalTokens      int `json:"totalTokens,omitempty"`
}

type StructuredResponse struct {
	Provider      string         `json:"provider"`
	Model         string         `json:"model"`
	ModelVersion  string         `json:"modelVersion,omitempty"`
	PromptVersion string         `json:"promptVersion"`
	SchemaVersion string         `json:"schemaVersion"`
	RawJSON       string         `json:"rawJson"`
	Parsed        map[string]any `json:"parsed"`
	Usage         TokenUsage     `json:"usage,omitempty"`
	Duration      time.Duration  `json:"duration"`
	OutputSHA256  string         `json:"outputSha256"`
}

type LLMProvider interface {
	GenerateStructuredOutput(ctx context.Context, req StructuredRequest) (StructuredResponse, error)
}
