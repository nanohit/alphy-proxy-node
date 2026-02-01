# Streaming Proxy Worker

A lightweight HLS proxy worker for distributed video streaming.

## Deployment

1. Fork/clone this repo to your GitHub account
2. Connect to Render.com (or Railway, Fly.io)
3. Set environment variables:
   - `NODE_SECRET`: Shared secret (must match coordinator)
   - `NODE_ID`: Unique identifier (e.g., "node-1")
   - `COORDINATOR_URL`: Optional URL for stats reporting

## Endpoints

- `GET /health` - Health check
- `GET /proxy/manifest/{encoded_url}` - Proxy HLS manifest
- `GET /proxy/segment/{encoded_url}` - Proxy HLS segment

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| NODE_SECRET | Yes | Shared authentication secret |
| NODE_ID | Yes | Unique node identifier |
| COORDINATOR_URL | No | URL to report stats |
| PORT | No | Server port (default: 8000) |
