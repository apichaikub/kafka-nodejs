module.exports = {
  kafkaBrokers: process.env.KAFKA_BROKERS || 'localhost:9092',
  kafkaTopic: process.env.KAFKA_TOPIC || 'update-order-status',
  kafkaGroupId: process.env.KAFKA_GROUP_ID || 'update-order-status-consumer',
  port: Number(process.env.PORT) || 3000,
};
