require('dotenv').config();

const { pool, initializeDatabase } = require('./db');
const { processImport } = require('./import-processor');
const { ensureKafkaTopic, kafka, topic } = require('./kafka');

const retryAttempts = Math.max(Number(process.env.KAFKA_RETRY_ATTEMPTS || 3), 1);
const retryDelay = Math.max(Number(process.env.KAFKA_RETRY_DELAY_MS || 5000), 0);

function delay(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function processMessage(message) {
  let importData;
  try {
    importData = JSON.parse(message.value.toString());
    if (!importData.importId || !importData.filePath) {
      throw new Error('Kafka message is missing importId or filePath');
    }
  } catch (error) {
    console.error('Skipping invalid Kafka import message', error);
    return;
  }

  for (let attempt = 1; attempt <= retryAttempts; attempt += 1) {
    try {
      await processImport(importData);
      return;
    } catch (error) {
      if (attempt === retryAttempts) {
        console.error(`Kafka import ${importData.importId} failed after ${attempt} attempts`, error);
        return;
      }
      await delay(retryDelay * (2 ** (attempt - 1)));
    }
  }
}

async function startKafkaWorker() {
  await initializeDatabase();
  await ensureKafkaTopic();

  const consumer = kafka.consumer({
    groupId: process.env.KAFKA_GROUP_ID || 'csv-import-workers',
    allowAutoTopicCreation: false,
  });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => processMessage(message),
  });

  console.log(`Kafka CSV import worker is listening to ${topic}`);

  const shutdown = async () => {
    await consumer.stop();
    await consumer.disconnect();
    await pool.end();
  };
  process.once('SIGINT', shutdown);
  process.once('SIGTERM', shutdown);
}

startKafkaWorker().catch((error) => {
  console.error('Failed to start Kafka worker', error);
  process.exitCode = 1;
});
