import * as http from 'http';

const GATEWAY_URL = 'http://127.0.0.1:8080/api/v1/logs';
const VALID_KEY = 'hydra-secret-key';

function sendLog(id: number, apiKey: string): Promise<number> {
  return new Promise((resolve) => {
    const payload = JSON.stringify({
      level: 'INFO',
      message: `User transaction processed. Sequence ID: ${id}`,
      service: 'payment-service',
      timestamp: Date.now()
    });

    const req = http.request({
      hostname: '127.0.0.1',
      port: 8080,
      path: '/api/v1/logs',
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': apiKey
      }
    }, (res) => {
      resolve(res.statusCode || 0);
    });

    req.on('error', () => {
      resolve(502); // Connection failed (e.g. gateway offline)
    });

    req.write(payload);
    req.end();
  });
}

async function runVerificationSuite() {
  console.log('🧪 Starting Hydra Integration & Performance Test Suite...\n');

  // Test 1: Verify Authentication Security
  console.log('🔒 Test 1: Sending request without API Key...');
  const authCode1 = await sendLog(0, '');
  console.log(`➡️  Gateway Response: HTTP ${authCode1} (Expected: 401)\n`);

  console.log('🔒 Test 2: Sending request with invalid API Key...');
  const authCode2 = await sendLog(0, 'wrong-key');
  console.log(`➡️  Gateway Response: HTTP ${authCode2} (Expected: 401)\n`);

  // Test 2: Verify Successful Ingestion
  console.log('✅ Test 3: Sending authorized request...');
  const successCode = await sendLog(100, VALID_KEY);
  console.log(`➡️  Gateway Response: HTTP ${successCode} (Expected: 202)\n`);

  if (successCode === 502) {
    console.log('⚠️  Make sure BOTH the TypeScript gateway and Java ingestor are running.');
    return;
  }

  // Test 3: Verify Rate Limiter & Backpressure
  const FLOOD_COUNT = 150;
  console.log(`⚡ Test 4: Flooding gateway with ${FLOOD_COUNT} requests in a burst to test Rate Limiting...`);
  
  const promises: Promise<number>[] = [];
  for (let i = 0; i < FLOOD_COUNT; i++) {
    promises.push(sendLog(200 + i, VALID_KEY));
  }

  const results = await Promise.all(promises);
  const successCount = results.filter(code => code === 202).length;
  const limitedCount = results.filter(code => code === 429).length;

  console.log(`➡️  Burst Complete. Statistics:`);
  console.log(`   - Successful Queueings (202 Accepted): ${successCount}`);
  console.log(`   - Rate Limited Blockings (429 Too Many): ${limitedCount}`);
  console.log(`\n🎉 Test suite complete!`);
}

runVerificationSuite();
