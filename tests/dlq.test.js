const request = require('supertest');
const { Queue, QueueEvents } = require('bullmq');
const Redis = require('ioredis');
const app = require('../src/app');
const { initDB, db } = require('../src/db/db');
const { startWorker } = require('../worker');
const dlqService = require('../src/services/dlq.service');

let worker;
let queue;
let queueEvents;
let redisConnection;

beforeAll(async () => {
  // Initialize in-memory sqlite DB for tests
  await initDB();
  
  redisConnection = new Redis(process.env.REDIS_URL || 'redis://127.0.0.1:6379', {
    maxRetriesPerRequest: null
  });
  
  queue = new Queue('webhook-events', { connection: redisConnection });
  queueEvents = new QueueEvents('webhook-events', { connection: redisConnection });
  
  // Start the worker to process the queue
  worker = await startWorker();
});

afterAll(async () => {
  if (worker) await worker.close();
  if (queue) await queue.close();
  if (queueEvents) await queueEvents.close();
  if (redisConnection) await redisConnection.quit();
  if (dlqService.redisConnection) await dlqService.redisConnection.quit();
  
  // Close sqlite db
  db.close();
});

describe('Webhook Dead-Letter Queue E2E', () => {
  it('should capture a webhook event in the DLQ after it exhausts 3 retries', async () => {
    const jobData = { simulateFailure: true, errorMessage: 'API Timeout', payloadId: 123 };
    
    // Add job with 3 attempts
    const job = await queue.add('webhook', jobData, {
      attempts: 3,
      backoff: { type: 'fixed', delay: 100 } // fast retries for tests
    });

    // Wait for the job to fail on all attempts
    await new Promise((resolve) => {
      let failedCount = 0;
      queueEvents.on('failed', async ({ jobId }) => {
        if (jobId === job.id) {
          const fetchedJob = await queue.getJob(jobId);
          if (fetchedJob && fetchedJob.attemptsMade === 3) {
            resolve();
          }
        }
      });
    });

    // Need a slight delay to ensure the worker's failed event handler finishes inserting into SQLite
    await new Promise(resolve => setTimeout(resolve, 500));

    // Verify it appears in the DLQ
    const res = await request(app).get('/queue/failed');
    expect(res.status).toBe(200);
    expect(res.body.length).toBeGreaterThanOrEqual(1);
    
    const dlqEvent = res.body.find(e => e.id === job.id);
    expect(dlqEvent).toBeDefined();
    expect(dlqEvent.payload.simulateFailure).toBe(true);
    expect(dlqEvent.error_reason).toContain('API Timeout');
    expect(dlqEvent.status).toBe('failed');
  }, 10000);

  it('should ensure the retry endpoint is idempotent', async () => {
    // First manually insert an event into the DLQ
    const eventId = 'test-idempotency-job';
    const payload = JSON.stringify({ simulateFailure: false });
    
    await new Promise((resolve, reject) => {
      db.run(
        `INSERT INTO dead_letter_queue (id, payload, error_reason) VALUES (?, ?, ?)`,
        [eventId, payload, 'Temporary network error'],
        (err) => err ? reject(err) : resolve()
      );
    });

    // Send 3 concurrent retry requests
    const promises = [
      request(app).post(`/queue/retry/${eventId}`),
      request(app).post(`/queue/retry/${eventId}`),
      request(app).post(`/queue/retry/${eventId}`)
    ];

    const responses = await Promise.all(promises);

    // Exactly one should succeed (200 OK)
    const successes = responses.filter(r => r.status === 200);
    const conflicts = responses.filter(r => r.status === 409 || r.status === 400);

    expect(successes.length).toBe(1);
    expect(successes[0].body.success).toBe(true);
    
    // The others should fail with Conflict or Bad Request (already retried)
    expect(conflicts.length).toBe(2);

    // Let's verify the database was updated
    const res = await request(app).get('/queue/failed');
    const updatedEvent = res.body.find(e => e.id === eventId);
    expect(updatedEvent.status).toBe('retried');
  });
});
