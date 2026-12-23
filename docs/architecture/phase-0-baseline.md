# Phase 0 Development Baseline

## Operating system

Ubuntu 20.04.6 LTS (Focal Fossa).

This is a temporary development environment. Its standard security support has ended.

## Runtime

- Go 1.27.x
- Node.js 24 LTS
- Next.js 16
- TypeScript

## Infrastructure

- Docker Engine
- Docker Compose
- MongoDB 8.0
- PostgreSQL 18
- RabbitMQ 4.4
- SeaweedFS

## Repository

Single monorepo.

## Services

- Poneglyph API: independent Go module
- Poneglyph Web: Next.js
- Great Sage: independent Go module

## Data ownership

Poneglyph is the canonical system of record.

Great Sage is the independent AI processing service.

## Initial deployment

Docker Compose on the local development machine.
