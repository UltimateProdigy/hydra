import * as http from 'http';
import * as url from 'url';

/**
 * A high-performance, in-memory Token Bucket rate limiter.
 * Limits incoming log streams on the edge before routing to ingestion buffers.
 */
class TokenBucket {
  private capacity: number;
  private refillRate: number; // Tokens added per second
  private tokens: number;
  private lastRefill: number;

  constructor(capacity: number, refillRate: number) {
    this.capacity = capacity;
    this.refillRate = refillRate;
    this.tokens = capacity;
    this.lastRefill = Date.now();
  }

  /**
   * Evaluates if a request is permitted. Thread-safe within a single Node.js event loop.
   */
  allow(): boolean {
    const now = Date.now();
    const elapsedSeconds = (now - this.lastRefill) / 1000;
    this.lastRefill = now;

    // Refill tokens based on elapsed time
    this.tokens = Math.min(this.capacity, this.tokens + (elapsedSeconds * this.refillRate));

    if (this.tokens >= 1) {
      this.tokens -= 1;
      return true;
    }
    return false;
  }
}

// Instantiate rate limiters: e.g. Max 100 bursts, refilling at 20 logs/sec
const rateLimiter = new TokenBucket(100, 20);
const BACKEND_PORT = 7070;

const gateway = http.createServer((req, res) => {
  const parsedUrl = url.parse(req.url || '', true);
  const path = parsedUrl.pathname;

  // ── Edge Ingestion Path ──
  if (req.method === 'POST' && path === '/api/v1/logs') {
    // 1. Enforce API Authentication
    const apiKey = req.headers['x-api-key'];
    if (!apiKey || apiKey !== 'hydra-secret-key') {
      res.writeHead(401, { 'Content-Type': 'text/plain' });
      res.end('Unauthorized: Missing or invalid API key.');
      return;
    }

    // 2. Enforce Edge Rate Limiting
    if (!rateLimiter.allow()) {
      res.writeHead(429, { 'Content-Type': 'text/plain', 'Retry-After': '1' });
      res.end('Too Many Requests: Rate limit exceeded.');
      return;
    }

    // 3. Proxy request to high-performance Java Netty Ingestor
    const proxyReq = http.request({
      hostname: '127.0.0.1',
      port: BACKEND_PORT,
      path: '/ingest',
      method: 'POST',
      headers: req.headers
    }, (proxyRes) => {
      res.writeHead(proxyRes.statusCode || 202, proxyRes.headers);
      proxyRes.pipe(res);
    });

    proxyReq.on('error', (err) => {
      res.writeHead(502, { 'Content-Type': 'text/plain' });
      res.end(`Bad Gateway: Downstream ingestor unreachable. Error: ${err.message}`);
    });

    // Pipe client upload stream directly to downstream proxy request
    req.pipe(proxyReq);
  } 
  else if (req.method === 'GET' && path === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('OK');
  } 
  else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not Found');
  }
});

gateway.listen(8080, () => {
  console.log('🚀 Hydra Edge Gateway listening on port 8080');
  console.log(`Proxying authorized log streams to Java Ingestor on port ${BACKEND_PORT}`);
});
