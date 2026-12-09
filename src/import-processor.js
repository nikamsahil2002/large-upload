const fs = require('node:fs');
const { Readable } = require('node:stream');
const { pipeline } = require('node:stream/promises');
const { parse } = require('csv-parse');
const { stringify } = require('csv-stringify');
const { copyFrom } = require('pg-copy-streams');
const { pool } = require('./db');

async function* stagingRecords(filePath, importId) {
  const parser = fs.createReadStream(filePath).pipe(parse({
    bom: true,
    skip_empty_lines: true,
    relax_column_count: true,
  }));
  let headers;
  let rowNumber = 0;

  for await (const record of parser) {
    if (!headers) {
      headers = record.map((header) => String(header).trim());
      if (headers.length === 0 || headers.some((header) => !header)) {
        throw new Error('CSV header contains an empty column name');
      }
      if (new Set(headers).size !== headers.length) {
        throw new Error('CSV header contains duplicate column names');
      }
      continue;
    }

    rowNumber += 1;
    const data = Object.create(null);
    for (let index = 0; index < headers.length; index += 1) {
      data[headers[index]] = record[index] === undefined ? null : record[index];
    }

    const errors = [];
    if (record.length !== headers.length) {
      errors.push(`Expected ${headers.length} columns but found ${record.length}`);
    }
    yield [importId, rowNumber, JSON.stringify(data), JSON.stringify(errors)];
  }

  if (!headers) {
    throw new Error('CSV file is empty or has no header row');
  }
}

async function processImport({ importId, filePath }) {
  const client = await pool.connect();

  try {
    await client.query(
      `UPDATE csv_imports
       SET status = 'processing', error_message = NULL, updated_at = now()
       WHERE id = $1`,
      [importId],
    );

    await client.query('BEGIN');
    await client.query('DELETE FROM csv_import_rows WHERE import_id = $1', [importId]);
    await pipeline(
      Readable.from(stagingRecords(filePath, importId)),
      stringify(),
      client.query(copyFrom(
        `COPY csv_import_rows (import_id, row_number, data, errors) FROM STDIN WITH (FORMAT csv)`,
      )),
    );
    await client.query(
      `UPDATE csv_imports
       SET row_count = (
             SELECT count(*) FROM csv_import_rows WHERE import_id = $1
           ),
           error_count = (
             SELECT count(*) FROM csv_import_rows
             WHERE import_id = $1 AND errors <> '[]'::jsonb
           ),
           status = CASE
             WHEN EXISTS (
               SELECT 1 FROM csv_import_rows
               WHERE import_id = $1 AND errors <> '[]'::jsonb
             ) THEN 'completed_with_errors'
             ELSE 'completed'
           END,
           updated_at = now()
       WHERE id = $1`,
      [importId],
    );
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch((rollbackError) => {
      console.error(`Unable to roll back import ${importId}`, rollbackError);
    });
    await client.query(
      `UPDATE csv_imports
       SET status = 'failed', error_message = $2, updated_at = now()
       WHERE id = $1`,
      [importId, error.message],
    );
    throw error;
  } finally {
    client.release();
  }
}

module.exports = { processImport };
