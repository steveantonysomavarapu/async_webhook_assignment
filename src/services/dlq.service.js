const { db } = require('../db/db');
const Redis = require('ioredis');
const { Queue } = require('bullmq');
require('dotenv').config();

const redisConnection = new Redis(process.env.REDIS_URL || 'redis://127.0.0.1:6379', {
  maxRetriesPerRequest: null
});
const webhookQueue = new Queue('webhook-events', { connection: redisConnection });

const captureFailedEvent = (job, error) => {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(job.data);
    const errorReason = error.message || String(error);
    
    db.run(
      `INSERT INTO dead_letter_queue (id, payload, error_reason) VALUES (?, ?, ?)`,
      [job.id, payload, errorReason],
      function (err) {
        if (err) return reject(err);
        resolve(this.lastID);
      }
    );
  });
};

const getFailedEvents = () => {
  return new Promise((resolve, reject) => {
    db.all(`SELECT * FROM dead_letter_queue ORDER BY created_at DESC`, (err, rows) => {
      if (err) return reject(err);
      resolve(rows.map(row => ({
        ...row,
        payload: JSON.parse(row.payload)
      })));
    });
  });
};

const getEventById = (id) => {
  return new Promise((resolve, reject) => {
    db.get(`SELECT * FROM dead_letter_queue WHERE id = ?`, [id], (err, row) => {
      if (err) return reject(err);
      resolve(row);
    });
  });
};

const updateEventStatus = (id, status) => {
  return new Promise((resolve, reject) => {
    db.run(`UPDATE dead_letter_queue SET status = ? WHERE id = ?`, [status, id], function(err) {
      if (err) return reject(err);
      resolve();
    });
  });
};

const retryFailedEvent = async (id) => {
  const lockKey = `lock:dlq_retry:${id}`;
  
  // Acquire idempotency lock using SET NX EX
  // Lock expires in 60 seconds to prevent deadlocks if the process crashes
  const acquired = await redisConnection.set(lockKey, 'locked', 'NX', 'EX', 60);
  
  if (!acquired) {
    const error = new Error('Retry already in progress for this event');
    error.status = 409;
    throw error;
  }

  try {
    const event = await getEventById(id);
    if (!event) {
      const error = new Error('Event not found in DLQ');
      error.status = 404;
      throw error;
    }

    if (event.status === 'retried') {
      const error = new Error('Event has already been retried');
      error.status = 400;
      throw error;
    }

    const payload = JSON.parse(event.payload);

    // Re-queue the event to BullMQ
    // Using a new job id so it doesn't conflict, but retaining the original data
    await webhookQueue.add('webhook', payload, {
      attempts: 3,
      backoff: { type: 'exponential', delay: 1000 }
    });

    // Update status
    await updateEventStatus(id, 'retried');
    
    return { success: true, message: 'Event successfully re-queued' };
  } finally {
    // Release the lock
    await redisConnection.del(lockKey);
  }
};

module.exports = {
  captureFailedEvent,
  getFailedEvents,
  retryFailedEvent,
  redisConnection
};
