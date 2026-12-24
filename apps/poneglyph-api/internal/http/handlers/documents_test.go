package handlers

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"poneglyph-api/internal/config"
)

func setupTestContext(
	method string,
	target string,
	body *bytes.Buffer,
	contentType string,
) (*gin.Context, *httptest.ResponseRecorder) {
	gin.SetMode(gin.TestMode)

	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)

	var requestBody io.Reader
	if body != nil {
		requestBody = body
	}

	request := httptest.NewRequest(
		method,
		target,
		requestBody,
	)

	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}

	context.Request = request

	return context, recorder
}

func TestValidDocumentType(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		expected bool
	}{
		{"agreement", "agreement", true},
		{"bill", "bill", true},
		{"identification document", "identification_document", true},
		{"empty", "", false},
		{"unknown", "unknown", false},
		{"wrong case", "Agreement", false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual := validDocumentType(test.value)
			if actual != test.expected {
				t.Fatalf("expected %v, got %v", test.expected, actual)
			}
		})
	}
}

func TestRespondError(t *testing.T) {
	context, recorder := setupTestContext(http.MethodGet, "/test", nil, "")

	respondError(context, http.StatusBadRequest, "test_error", "Test message")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, recorder.Code)
	}

	body := recorder.Body.String()
	if !strings.Contains(body, "test_error") {
		t.Fatalf("error response does not contain expected code: %s", body)
	}

	if !strings.Contains(body, "Test message") {
		t.Fatalf("error response does not contain expected message: %s", body)
	}
}

func TestUploadRejectsInvalidDocumentType(t *testing.T) {
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	_ = writer.WriteField("documentType", "unknown")
	_ = writer.Close()

	context, recorder := setupTestContext(
		http.MethodPost,
		"/documents",
		body,
		writer.FormDataContentType(),
	)

	handler := &DocumentHandler{
		Config: &config.Config{MaxFileSizeMB: 50},
	}

	handler.Upload(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d: %s", http.StatusBadRequest, recorder.Code, recorder.Body.String())
	}

	if !strings.Contains(recorder.Body.String(), "invalid_document_type") {
		t.Fatalf("expected invalid_document_type response, got: %s", recorder.Body.String())
	}
}

func TestUploadRejectsNonPDFExtension(t *testing.T) {
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	_ = writer.WriteField("documentType", "agreement")

	filePart, err := writer.CreateFormFile("file", "sample.txt")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := filePart.Write([]byte("This is not a PDF")); err != nil {
		t.Fatal(err)
	}

	_ = writer.Close()

	context, recorder := setupTestContext(
		http.MethodPost,
		"/documents",
		body,
		writer.FormDataContentType(),
	)

	handler := &DocumentHandler{
		Config: &config.Config{MaxFileSizeMB: 50},
	}

	handler.Upload(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d: %s", http.StatusBadRequest, recorder.Code, recorder.Body.String())
	}

	if !strings.Contains(recorder.Body.String(), "invalid_file_extension") {
		t.Fatalf("expected invalid_file_extension response, got: %s", recorder.Body.String())
	}
}

func TestUploadRejectsMissingFile(t *testing.T) {
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	_ = writer.WriteField("documentType", "agreement")
	_ = writer.Close()

	context, recorder := setupTestContext(
		http.MethodPost,
		"/documents",
		body,
		writer.FormDataContentType(),
	)

	handler := &DocumentHandler{
		Config: &config.Config{MaxFileSizeMB: 50},
	}

	handler.Upload(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, recorder.Code)
	}

	if !strings.Contains(recorder.Body.String(), "file_required") {
		t.Fatalf("expected file_required response, got: %s", recorder.Body.String())
	}
}
