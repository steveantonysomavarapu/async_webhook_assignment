const express = require('express');
const dlqRoutes = require('./routes/dlq.routes');
const { initDB } = require('./db/db');

const app = express();

app.use(express.json());

app.use('/queue', dlqRoutes);

// Initialize DB on startup
if (process.env.NODE_ENV !== 'test') {
  initDB().then(() => {
    console.log('Database initialized');
  }).catch(err => {
    console.error('Failed to initialize database', err);
  });
}

module.exports = app;
