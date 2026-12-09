require('dotenv').config();

const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const express = require('express');
const multer = require('multer');
const { pool, initializeDatabase } = require('./db');
const { connection, importQueue } = require('./queue');
const { disconnectProducer, publishImport } = require('./kafka');

const app = express();
const uploadDirectory = path.resolve(process.env.UPLOAD_DIR || './uploads');
const maxFileSize = Number(process.env.MAX_FILE_SIZE_BYTES || 1024 ** 3);

fs.mkdirSync(uploadDirectory, { recursive: true });
app.use(express.json());

const upload = multer({
  storage: multer.diskStorage({
    destination: uploadDirectory,
    filename: (req, file, callback) => {
      req.importId = crypto.randomUUID();
      callback(null, `${req.importId}.csv`);
    },
  }),
  limits: { fileSize: maxFileSize, files: 1 },
  fileFilter: (req, file, callback) => {
    if (path.extname(file.originalname).toLowerCase() !== '.csv') {
      callback(new Error('Only .csv files are accepted'));
      return;
    }
    callback(null, true);
  },
});

app.get('/health', async (req, res, next) => {
  try {
    await pool.query('SELECT 1');
    await connection.ping();
    res.json({ status: 'ok' });
  } catch (error) {
    next(error);
  }
});

async function submitImport(req, res, next, enqueue, queueName) {
  if (!req.file) {
    res.status(400).json({ error: 'Upload a CSV file using the "file" field' });
    return;
  }

  try {
    await pool.query(
      `INSERT INTO csv_imports (id, original_filename, status)
       VALUES ($1, $2, 'queued')`,
      [req.importId, req.file.originalname],
    );
    await enqueue({ importId: req.importId, filePath: req.file.path });
    const response = { id: req.importId, status: 'queued' };
    if (queueName === 'kafka') {
      response.queue = queueName;
    }
    res.status(202).json(response);
  } catch (error) {
    await pool.query(
      `UPDATE csv_imports
       SET status = 'failed', error_message = $2, updated_at = now()
       WHERE id = $1`,
      [req.importId, 'Unable to queue import'],
    ).catch((updateError) => {
      console.error('Unable to record queue failure', updateError);
    });
    next(error);
  }
}

app.post('/api/imports', upload.single('file'), (req, res, next) => (
  submitImport(
    req,
    res,
    next,
    ({ importId, filePath }) => importQueue.add(
      'process-csv',
      { importId, filePath },
      {
        attempts: 3,
        backoff: { type: 'exponential', delay: 5000 },
        removeOnComplete: 1000,
        removeOnFail: 5000,
      },
    ),
    'bullmq',
  )
));

app.post('/api/imports/kafka', upload.single('file'), (req, res, next) => (
  submitImport(req, res, next, publishImport, 'kafka')
));

app.get('/api/imports/:id', async (req, res, next) => {
  try {
    const result = await pool.query(
      `SELECT id, original_filename, status, row_count, error_count,
              error_message, created_at, updated_at
       FROM csv_imports WHERE id = $1`,
      [req.params.id],
    );
    if (result.rowCount === 0) {
      res.status(404).json({ error: 'Import not found' });
      return;
    }
    res.json(result.rows[0]);
  } catch (error) {
    next(error);
  }
});

app.get('/api/imports/:id/errors', async (req, res, next) => {
  const limit = Math.min(Math.max(Number(req.query.limit) || 100, 1), 1000);
  const offset = Math.max(Number(req.query.offset) || 0, 0);

  try {
    const result = await pool.query(
      `SELECT row_number, data, errors
       FROM csv_import_rows
       WHERE import_id = $1 AND errors <> '[]'::jsonb
       ORDER BY row_number
       LIMIT $2 OFFSET $3`,
      [req.params.id, limit, offset],
    );
    res.json({ rows: result.rows, limit, offset });
  } catch (error) {
    next(error);
  }
});

app.use((error, req, res, next) => {
  if (res.headersSent) {
    next(error);
    return;
  }
  if (error instanceof multer.MulterError && error.code === 'LIMIT_FILE_SIZE') {
    res.status(413).json({ error: `File exceeds the ${maxFileSize}-byte upload limit` });
    return;
  }
  if (error.message === 'Only .csv files are accepted') {
    res.status(400).json({ error: error.message });
    return;
  }
  console.error(error);
  res.status(500).json({ error: 'Internal server error' });
});

const port = Number(process.env.PORT || 3000);
initializeDatabase()
  .then(() => {
    const server = app.listen(port, () => {
      console.log(`CSV import API listening on port ${port}`);
    });
    server.requestTimeout = Number(process.env.REQUEST_TIMEOUT_MS || 30 * 60 * 1000);
  })
  .catch((error) => {
    console.error('Failed to initialize database', error);
    process.exitCode = 1;
  });

async function shutdown() {
  await importQueue.close();
  await connection.quit();
  await disconnectProducer();
  await pool.end();
}

process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);
