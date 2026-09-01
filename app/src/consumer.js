const Kafka = require('node-rdkafka');
const { kafkaBrokers, kafkaTopic, kafkaGroupId } = require('./config');

function createConsumer(onMessage) {
  const consumer = new Kafka.KafkaConsumer(
    {
      'metadata.broker.list': kafkaBrokers,
      'group.id': kafkaGroupId,
      // Commits are made manually, one message at a time, so processing stays FIFO
      // (offset order) instead of racing ahead of an auto-commit timer.
      'enable.auto.commit': false,
    },
    { 'auto.offset.reset': 'earliest' },
  );

  consumer.on('ready', () => {
    console.log(`[consumer] connected to ${kafkaBrokers}, subscribing to "${kafkaTopic}"`);
    consumer.subscribe([kafkaTopic]);
    consumer.consume();
  });

  consumer.on('data', (data) => {
    let payload;
    try {
      payload = JSON.parse(data.value.toString());
    } catch (err) {
      console.error('[consumer] failed to parse message', err);
      consumer.commitMessage(data);
      return;
    }
    console.log('[consumer] received', {
      partition: data.partition,
      offset: data.offset,
      key: data.key && data.key.toString(),
      payload,
    });
    if (onMessage) onMessage(payload, data);
    // Commit only after the message is fully handled, and before the next 'data' event
    // fires, so offsets never advance ahead of processing.
    consumer.commitMessage(data);
  });

  consumer.on('event.error', (err) => {
    console.error('[consumer] error', err);
  });

  consumer.connect();

  function disconnect() {
    return new Promise((resolve) => consumer.disconnect(resolve));
  }

  return { consumer, disconnect };
}

module.exports = { createConsumer };
