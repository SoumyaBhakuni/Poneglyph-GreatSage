package ocr

import "github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/pdf"

type PageResult struct {
	PageNumber int              `json:"pageNumber"`
	Text       string           `json:"text"`
	Confidence float64          `json:"confidence"`
	Bounds     *pdf.BoundingBox `json:"bounds,omitempty"`
	ErrorCode  string           `json:"errorCode,omitempty"`
	ErrorMsg   string           `json:"errorMessage,omitempty"`
}
