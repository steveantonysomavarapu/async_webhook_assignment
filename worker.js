const { Worker } = require('bullmq');
const Redis = require('ioredis');
const { captureFailedEvent } = require('./src/services/dlq.service');
const { initDB } = require('./src/db/db');
require('dotenv').config();

const redisConnection = new Redis(process.env.REDIS_URL || 'redis://127.0.0.1:6379', {
  maxRetriesPerRequest: null
});

const startWorker = async () => {
  if (process.env.NODE_ENV !== 'test') {
    await initDB();
    console.log('Worker: Database initialized');
  }

  const worker = new Worker('webhook-events', async (job) => {
    console.log(`Processing job ${job.id} - Attempt ${job.attemptsMade + 1}`);
    
    // Simulate failing webhook if payload has simulateFailure = true or malformed
    if (job.data.simulateFailure) {
      throw new Error(job.data.errorMessage || 'Simulated Webhook Failure');
    }
    
    return { success: true };
  }, { 
    connection: redisConnection,
    concurrency: 1
  });

  worker.on('failed', async (job, err) => {
    console.error(`Job ${job.id} failed. Attempt: ${job.attemptsMade}`);
    
    // Check if retries are exhausted. Note that attemptsMade will be equal to opts.attempts when exhausted.
    // However, BullMQ job.opts.attempts might be undefined if not set. Default is 0. 
    // We configured it as 3 in tests and in the retry service.
    const maxAttempts = job.opts.attempts || 1;
    if (job.attemptsMade >= maxAttempts) {
      console.log(`Job ${job.id} has exhausted retries. Capturing to DLQ.`);
      try {
        await captureFailedEvent(job, err);
        console.log(`Job ${job.id} captured to DLQ successfully.`);
      } catch (dlqErr) {
        console.error('Failed to capture to DLQ:', dlqErr);
      }
    }
  });

  worker.on('completed', (job) => {
    console.log(`Job ${job.id} completed successfully`);
  });

  return worker;
};

if (require.main === module) {
  startWorker().catch(err => {
    console.error('Worker failed to start', err);
    process.exit(1);
  });
}

module.exports = { startWorker };
