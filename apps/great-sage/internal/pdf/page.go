package pdf

type TextSource string

const (
	TextSourceEmbedded TextSource = "embedded"
	TextSourceOCR      TextSource = "ocr"
	TextSourceHybrid   TextSource = "hybrid"
)

type BoundingBox struct {
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

type Page struct {
	PageNumber    int          `json:"pageNumber"`
	Text          string       `json:"text"`
	Source        TextSource   `json:"source"`
	NeedsOCR      bool         `json:"needsOcr"`
	OCRConfidence *float64     `json:"ocrConfidence,omitempty"`
	Bounds        *BoundingBox `json:"bounds,omitempty"`
	ErrorCode     string       `json:"errorCode,omitempty"`
}

type DocumentInspection struct {
	PageCount int               `json:"pageCount"`
	Encrypted bool              `json:"encrypted"`
	Title     string            `json:"title,omitempty"`
	Author    string            `json:"author,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}
