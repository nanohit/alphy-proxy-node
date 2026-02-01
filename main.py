"""
Alphy Proxy Node - Distributed HLS Proxy Worker
This node proxies HLS streams and reports bandwidth usage back to coordinator.
Deploy multiple instances across different platforms to distribute bandwidth.
"""

import os
import time
import asyncio
import hashlib
import base64
from urllib.parse import urlparse, urljoin
from typing import Optional
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response, HTTPException, Header, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

# Configuration from environment
NODE_SECRET = os.getenv("NODE_SECRET", "change-me-in-production")
COORDINATOR_URL = os.getenv("COORDINATOR_URL", "")  # Optional: for reporting
NODE_ID = os.getenv("NODE_ID", "node-1")
REPORT_INTERVAL = int(os.getenv("REPORT_INTERVAL", "60"))  # seconds

# Bandwidth tracking
bandwidth_stats = {
    "bytes_in": 0,
    "bytes_out": 0,
    "requests": 0,
    "streams_served": 0,
    "start_time": time.time(),
    "last_report": time.time()
}

# HTTP client for proxying
http_client: Optional[httpx.AsyncClient] = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(30.0, connect=10.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20)
    )

    # Start background reporter if coordinator URL is set
    if COORDINATOR_URL:
        asyncio.create_task(report_bandwidth_loop())

    yield

    await http_client.aclose()

app = FastAPI(title=f"Alphy Proxy Node ({NODE_ID})", lifespan=lifespan)

# CORS - allow all origins since coordinator will handle auth
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def verify_request(auth_header: Optional[str]) -> bool:
    """Verify request comes from coordinator or authorized client"""
    if not auth_header:
        return False
    try:
        # Format: "Bearer <base64(timestamp:hash)>"
        if not auth_header.startswith("Bearer "):
            return False
        token = auth_header[7:]
        decoded = base64.b64decode(token).decode()
        timestamp_str, provided_hash = decoded.split(":", 1)
        timestamp = int(timestamp_str)

        # Check timestamp is within 5 minutes
        if abs(time.time() - timestamp) > 300:
            return False

        # Verify hash
        expected_hash = hashlib.sha256(f"{timestamp}:{NODE_SECRET}".encode()).hexdigest()[:16]
        return provided_hash == expected_hash
    except Exception:
        return False


def generate_auth_token() -> str:
    """Generate auth token for outgoing requests"""
    timestamp = int(time.time())
    hash_val = hashlib.sha256(f"{timestamp}:{NODE_SECRET}".encode()).hexdigest()[:16]
    token = base64.b64encode(f"{timestamp}:{hash_val}".encode()).decode()
    return f"Bearer {token}"


@app.get("/health")
async def health_check():
    """Health check endpoint for coordinator"""
    uptime = time.time() - bandwidth_stats["start_time"]
    return {
        "status": "healthy",
        "node_id": NODE_ID,
        "uptime_seconds": int(uptime),
        "stats": {
            "bytes_out": bandwidth_stats["bytes_out"],
            "bytes_out_mb": round(bandwidth_stats["bytes_out"] / (1024 * 1024), 2),
            "requests": bandwidth_stats["requests"],
            "streams_served": bandwidth_stats["streams_served"]
        }
    }


@app.get("/stats")
async def get_stats(authorization: Optional[str] = Header(None)):
    """Detailed stats (requires auth)"""
    if not verify_request(authorization):
        raise HTTPException(status_code=401, detail="Unauthorized")

    uptime = time.time() - bandwidth_stats["start_time"]
    return {
        "node_id": NODE_ID,
        "uptime_seconds": int(uptime),
        "bytes_in": bandwidth_stats["bytes_in"],
        "bytes_out": bandwidth_stats["bytes_out"],
        "bytes_out_gb": round(bandwidth_stats["bytes_out"] / (1024 * 1024 * 1024), 3),
        "requests": bandwidth_stats["requests"],
        "streams_served": bandwidth_stats["streams_served"],
        "avg_request_size_kb": round(
            bandwidth_stats["bytes_out"] / max(bandwidth_stats["requests"], 1) / 1024, 2
        )
    }


@app.get("/proxy/manifest/{encoded_url:path}")
async def proxy_manifest(
    encoded_url: str,
    request: Request,
    authorization: Optional[str] = Header(None),
    auth: Optional[str] = Query(None)  # Also accept auth via query param
):
    """
    Proxy HLS manifest (.m3u8) and rewrite segment URLs to go through this proxy
    Auth can be passed via header OR query parameter (for video players)
    """
    # Check header first, then query param
    auth_to_verify = authorization or auth
    if not verify_request(auth_to_verify):
        raise HTTPException(status_code=401, detail="Unauthorized")

    try:
        # Decode the URL
        original_url = base64.urlsafe_b64decode(encoded_url.encode()).decode()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid encoded URL")

    try:
        # Fetch the manifest
        response = await http_client.get(original_url, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://rezka.ag/"
        })

        bandwidth_stats["bytes_in"] += len(response.content)
        bandwidth_stats["requests"] += 1
        bandwidth_stats["streams_served"] += 1

        if response.status_code != 200:
            raise HTTPException(status_code=response.status_code, detail="Upstream error")

        content = response.text
        base_url = original_url.rsplit("/", 1)[0] + "/"

        # Rewrite segment URLs in the manifest
        lines = content.split("\n")
        rewritten_lines = []

        for line in lines:
            line = line.strip()
            if not line:
                rewritten_lines.append(line)
                continue

            if line.startswith("#"):
                # Handle URI= in tags (like #EXT-X-KEY)
                if "URI=" in line:
                    import re
                    def rewrite_uri(match):
                        uri = match.group(1)
                        if not uri.startswith("http"):
                            uri = urljoin(base_url, uri)
                        encoded = base64.urlsafe_b64encode(uri.encode()).decode()
                        return f'URI="{request.url.scheme}://{request.url.netloc}/proxy/segment/{encoded}"'
                    line = re.sub(r'URI="([^"]+)"', rewrite_uri, line)
                rewritten_lines.append(line)
            else:
                # This is a segment URL
                segment_url = line if line.startswith("http") else urljoin(base_url, line)
                encoded_segment = base64.urlsafe_b64encode(segment_url.encode()).decode()
                # Use same host as the request came from
                proxy_url = f"{request.url.scheme}://{request.url.netloc}/proxy/segment/{encoded_segment}"
                rewritten_lines.append(proxy_url)

        rewritten_content = "\n".join(rewritten_lines)
        bandwidth_stats["bytes_out"] += len(rewritten_content.encode())

        return Response(
            content=rewritten_content,
            media_type="application/vnd.apple.mpegurl",
            headers={
                "Cache-Control": "no-cache",
                "Access-Control-Allow-Origin": "*"
            }
        )

    except httpx.RequestError as e:
        raise HTTPException(status_code=502, detail=f"Failed to fetch manifest: {str(e)}")


@app.get("/proxy/segment/{encoded_url:path}")
async def proxy_segment(
    encoded_url: str,
    authorization: Optional[str] = Header(None)
):
    """
    Proxy HLS segment (.ts) - streams the content to minimize memory usage
    Note: Segments don't require auth header (called directly by video player)
    """
    try:
        original_url = base64.urlsafe_b64decode(encoded_url.encode()).decode()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid encoded URL")

    try:
        # Stream the segment
        req = http_client.build_request("GET", original_url, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://rezka.ag/"
        })

        response = await http_client.send(req, stream=True)
        bandwidth_stats["requests"] += 1

        if response.status_code != 200:
            await response.aclose()
            raise HTTPException(status_code=response.status_code, detail="Upstream error")

        content_length = response.headers.get("content-length")
        if content_length:
            bandwidth_stats["bytes_in"] += int(content_length)
            bandwidth_stats["bytes_out"] += int(content_length)

        async def stream_content():
            try:
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    yield chunk
            finally:
                await response.aclose()

        headers = {
            "Content-Type": response.headers.get("content-type", "video/mp2t"),
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "max-age=3600"  # Cache segments for 1 hour
        }
        if content_length:
            headers["Content-Length"] = content_length

        return StreamingResponse(
            stream_content(),
            headers=headers
        )

    except httpx.RequestError as e:
        raise HTTPException(status_code=502, detail=f"Failed to fetch segment: {str(e)}")


async def report_bandwidth_loop():
    """Background task to report bandwidth to coordinator"""
    while True:
        await asyncio.sleep(REPORT_INTERVAL)
        if COORDINATOR_URL:
            try:
                await http_client.post(
                    f"{COORDINATOR_URL}/api/node/report",
                    json={
                        "node_id": NODE_ID,
                        "stats": {
                            "bytes_out": bandwidth_stats["bytes_out"],
                            "requests": bandwidth_stats["requests"],
                            "streams_served": bandwidth_stats["streams_served"]
                        }
                    },
                    headers={"Authorization": generate_auth_token()},
                    timeout=10.0
                )
                bandwidth_stats["last_report"] = time.time()
            except Exception as e:
                print(f"Failed to report to coordinator: {e}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
