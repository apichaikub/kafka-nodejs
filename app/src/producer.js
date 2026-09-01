const { randomUUID } = require('crypto');
const Kafka = require('node-rdkafka');
const { kafkaBrokers, kafkaTopic } = require('./config');

function createProducer() {
  const producer = new Kafka.Producer({
    'metadata.broker.list': kafkaBrokers,
    'dr_cb': true,
  });

  const pending = new Map();

  const ready = new Promise((resolve, reject) => {
    producer.on('ready', () => {
      console.log(`[producer] connected to ${kafkaBrokers}`);
      producer.setPollInterval(100);
      resolve();
    });
    producer.on('event.error', (err) => {
      console.error('[producer] error', err);
      reject(err);
    });
  });

  producer.on('delivery-report', (err, report) => {
    const id = report.opaque;
    const waiter = pending.get(id);
    if (!waiter) return;
    pending.delete(id);

    if (err) {
      console.error('[producer] delivery failed', err);
      waiter.reject(err);
    } else {
      console.log('[producer] delivered', {
        topic: report.topic,
        partition: report.partition,
        offset: report.offset,
      });
      waiter.resolve(report);
    }
  });

  producer.connect();

  // Sends one message and resolves only once the broker has acknowledged it (synchronous send).
  async function sendOrderStatus(message, key) {
    await ready;
    const id = randomUUID();
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      try {
        producer.produce(
          kafkaTopic,
          null, // let Kafka assign partition (routed by key)
          Buffer.from(JSON.stringify(message)),
          key || message.orderId || null,
          Date.now(),
          id,
        );
      } catch (err) {
        pending.delete(id);
        reject(err);
      }
    });
  }

  // Sends a batch and waits for every message to be acknowledged before resolving.
  async function sendOrderStatuses(messages) {
    return Promise.all(messages.map((message) => sendOrderStatus(message, message.orderId)));
  }

  function disconnect() {
    return new Promise((resolve) => producer.disconnect(resolve));
  }

  return { ready, sendOrderStatus, sendOrderStatuses, disconnect };
}

module.exports = { createProducer };
