const { Kafka } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092')
  .split(',')
  .map((broker) => broker.trim())
  .filter(Boolean);
const topic = process.env.KAFKA_TOPIC || 'csv-imports';
const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || 'large-upload',
  brokers,
});
const producer = kafka.producer({ allowAutoTopicCreation: false });

let topicReady;
let producerReady;

async function ensureKafkaTopic() {
  if (!topicReady) {
    topicReady = (async () => {
      const admin = kafka.admin();
      await admin.connect();
      try {
        await admin.createTopics({
          waitForLeaders: true,
          topics: [{
            topic,
            numPartitions: Number(process.env.KAFKA_PARTITIONS || 3),
            replicationFactor: Number(process.env.KAFKA_REPLICATION_FACTOR || 1),
          }],
        });
      } finally {
        await admin.disconnect();
      }
    })().catch((error) => {
      topicReady = undefined;
      throw error;
    });
  }
  await topicReady;
}

async function connectProducer() {
  if (!producerReady) {
    producerReady = producer.connect().catch((error) => {
      producerReady = undefined;
      throw error;
    });
  }
  await producerReady;
}

async function publishImport(importData) {
  await ensureKafkaTopic();
  await connectProducer();
  await producer.send({
    topic,
    messages: [{
      key: importData.importId,
      value: JSON.stringify(importData),
    }],
  });
}

async function disconnectProducer() {
  if (producerReady) {
    await producer.disconnect();
    producerReady = undefined;
  }
}

module.exports = {
  disconnectProducer,
  ensureKafkaTopic,
  kafka,
  publishImport,
  topic,
};
