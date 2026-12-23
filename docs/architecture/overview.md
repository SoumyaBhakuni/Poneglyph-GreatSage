# Poneglyph and Great Sage Architecture

## Poneglyph

Poneglyph owns:

- Original documents
- Document metadata
- Processing orchestration
- Extraction review
- Corrections and approvals
- Canonical entities
- Canonical relationships
- Search and audit history

## Great Sage

Great Sage owns:

- AI processing
- PDF reading
- OCR
- Classification
- Structured extraction
- Entity candidates
- Relationship suggestions
- Model and prompt history
- Feedback processing

## Infrastructure

- MongoDB: Poneglyph database
- PostgreSQL: Great Sage database
- RabbitMQ: messaging
- SeaweedFS: object storage

## Communication

Poneglyph and Great Sage communicate through versioned RabbitMQ event contracts.

Neither service directly queries the other service's database.
