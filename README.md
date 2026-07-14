# Webhook Dead-Letter Queue (DLQ)

This project provides a failure management layer for webhook events using Express, BullMQ, Redis, and SQLite.

When a webhook event exhausts its maximum retries (default 3), it is caught and placed into a Dead-Letter Queue (DLQ) backed by SQLite, ensuring no events are silently dropped. You can then view failed events and manually re-queue them. Idempotency is enforced using a Redis lock to guarantee that a retry is never processed multiple times concurrently.

## Architecture

```mermaid
flowchart TD
    Client((Client)) -->|POST /queue/retry/:id| API(Express API)
    Client -->|GET /queue/failed| API
    
    subgraph Core
        Worker(BullMQ Worker)
        API
        DLQ(DLQ Service)
    end
    
    subgraph Storage
        Redis[(Redis)]
        SQLite[(SQLite)]
    end

    API -->|Acquire Lock| Redis
    API -->|Read DLQ| SQLite
    API -->|Re-queue event| Redis
    
    Worker -->|Fetch job| Redis
    Worker -.->|Fails 3x| DLQ
    DLQ -->|Save failed event| SQLite
```

## Setup Instructions

1. **Install Node.js Dependencies**
   ```bash
   npm install
   ```

2. **Ensure Redis is running**
   The application requires Redis for queue management and idempotency locks.
   ```bash
   brew install redis
   brew services start redis
   ```
   Or using Docker:
   ```bash
   docker run -d -p 6379:6379 redis:alpine
   ```

3. **Database**
   The SQLite database (`dlq.sqlite`) is automatically created when the worker or server starts.

## Running Tests

Run the Jest test suite to verify the E2E capture logic and endpoint idempotency:
```bash
npm test
```

## Reproducing the DLQ Capture and Idempotency Demo

1. **Start the Worker**
   ```bash
   node worker.js
   ```

2. **Start the Express API** (in a new terminal)
   ```bash
   node src/app.js
   ```

3. **Simulate a Webhook Failure**
   To simulate an event failing 3 times, you can add an event to the BullMQ queue manually (e.g., using a quick script):
   ```javascript
   const { Queue } = require('bullmq');
   const q = new Queue('webhook-events');
   q.add('webhook', { simulateFailure: true, payloadId: 101 }, { attempts: 3 });
   ```
   The worker will log 3 failures and capture it to the DLQ.

4. **View Failed Events**
   ```bash
   curl http://localhost:3000/queue/failed
   ```

5. **Retry Failed Event (Idempotency Demo)**
   Assuming the failed event has ID `1`, open two terminals and run simultaneously:
   ```bash
   curl -X POST http://localhost:3000/queue/retry/1
   ```
   One will return `200 OK`, while the other will return `409 Conflict` (or `400 Bad Request` if it finishes so fast it's already marked retried).
