package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLocalClient_GenerateStructuredOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "qwen2.5:7b",
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": `{"invoiceNumber":"INV-100","invoiceDate":"2026-12-29"}`,
					},
				},
			},
			"usage": map[string]any{
				"prompt_tokens":     10,
				"completion_tokens": 12,
				"total_tokens":      22,
			},
		})
	}))
	defer srv.Close()

	client := NewLocalClient(srv.URL, "qwen2.5:7b", 5*time.Second, 1024*1024)
	resp, err := client.GenerateStructuredOutput(context.Background(), StructuredRequest{
		DocumentType:  "bill",
		SchemaVersion: "bill.v1",
		PromptVersion: "v1",
		SystemPrompt:  "Return JSON.",
		UserPrompt:    "Extract invoice.",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Parsed["invoiceNumber"] != "INV-100" {
		t.Fatalf("unexpected parsed output: %+v", resp.Parsed)
	}
	if resp.OutputSHA256 == "" || resp.Usage.TotalTokens != 22 {
		t.Fatalf("unexpected metadata: %+v", resp)
	}
}
