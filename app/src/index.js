const express = require('express');
const { port } = require('./config');
const { createProducer } = require('./producer');
const { createConsumer } = require('./consumer');

const app = express();
app.use(express.json());

// orderId is not unique here: the same order can appear multiple times
// (repeat status updates), so consumed messages are kept as an ordered log.
const orderStatusLog = [];

const { sendOrderStatuses } = createProducer();

createConsumer((message) => {
  if (message && message.orderId) {
    orderStatusLog.push(message);
  }
});

app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

app.post('/orders/status', async (req, res) => {
  const orders = req.body;

  if (!Array.isArray(orders) || orders.length === 0) {
    return res.status(400).json({ error: 'request body must be a non-empty array of { orderId, status }' });
  }
  if (orders.some((o) => !o || !o.orderId || !o.status)) {
    return res.status(400).json({ error: 'each item requires orderId and status' });
  }

  const messages = orders.map((o) => ({
    orderId: o.orderId,
    status: o.status,
    updatedAt: new Date().toISOString(),
  }));

  try {
    // Waits for broker acknowledgement of every message before responding (synchronous send).
    await sendOrderStatuses(messages);
    res.status(202).json({ published: messages });
  } catch (err) {
    console.error('[api] failed to publish messages', err);
    res.status(500).json({ error: 'failed to publish messages' });
  }
});

app.get('/orders/status', (req, res) => {
  res.json(orderStatusLog);
});

app.listen(port, () => {
  console.log(`[http] listening on port ${port}`);
});
