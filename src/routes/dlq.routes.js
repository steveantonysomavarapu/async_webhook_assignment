const express = require('express');
const router = express.Router();
const dlqService = require('../services/dlq.service');

// GET /queue/failed
router.get('/failed', async (req, res) => {
  try {
    const events = await dlqService.getFailedEvents();
    res.json(events);
  } catch (error) {
    console.error('Error fetching failed events:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

// POST /queue/retry/:id
router.post('/retry/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const result = await dlqService.retryFailedEvent(id);
    res.json(result);
  } catch (error) {
    if (error.status === 409) {
      return res.status(409).json({ error: error.message });
    }
    if (error.status === 404) {
      return res.status(404).json({ error: error.message });
    }
    if (error.status === 400) {
      return res.status(400).json({ error: error.message });
    }
    console.error('Error retrying event:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

module.exports = router;
