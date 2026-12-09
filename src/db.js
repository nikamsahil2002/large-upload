const { Pool } = require('pg');

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 10),
});

async function initializeDatabase() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS csv_imports (
      id uuid PRIMARY KEY,
      original_filename text NOT NULL,
      status text NOT NULL CHECK (status IN (
        'queued', 'processing', 'completed', 'completed_with_errors', 'failed'
      )),
      row_count bigint NOT NULL DEFAULT 0,
      error_count bigint NOT NULL DEFAULT 0,
      error_message text,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS csv_import_rows (
      import_id uuid NOT NULL REFERENCES csv_imports(id) ON DELETE CASCADE,
      row_number bigint NOT NULL,
      data jsonb NOT NULL,
      errors jsonb NOT NULL DEFAULT '[]'::jsonb,
      PRIMARY KEY (import_id, row_number)
    );

    CREATE INDEX IF NOT EXISTS csv_import_rows_errors_idx
      ON csv_import_rows (import_id, row_number)
      WHERE errors <> '[]'::jsonb;
  `);
}

module.exports = { pool, initializeDatabase };
