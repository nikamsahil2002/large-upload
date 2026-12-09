require('dotenv').config();

const { Worker } = require('bullmq');
const { pool, initializeDatabase } = require('./db');
const { connection } = require('./queue');
const { processImport } = require('./import-processor');

async function startWorker() {
  await initializeDatabase();
  const worker = new Worker('csv-imports', (job) => processImport(job.data), {
    connection,
    concurrency: Number(process.env.UPLOAD_CONCURRENCY || 2),
  });

  worker.on('failed', (job, error) => {
    console.error(`Import job ${job && job.id} failed`, error);
  });
  console.log('CSV import worker is running');

  const shutdown = async () => {
    await worker.close();
    await connection.quit();
    await pool.end();
  };
  process.once('SIGINT', shutdown);
  process.once('SIGTERM', shutdown);
}

startWorker().catch((error) => {
  console.error('Failed to start worker', error);
  process.exitCode = 1;
});
