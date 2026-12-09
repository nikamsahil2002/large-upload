# Large CSV import service

Express accepts CSV uploads to disk and queues imports in either BullMQ or
Kafka. Separate workers stream CSV rows into PostgreSQL staging tables using
`COPY FROM STDIN`, so the whole file is not buffered in application memory.

## Requirements

- Node.js 20+
- PostgreSQL
- Redis
- Kafka (for the Kafka endpoint and worker)

Copy `.env.example` to `.env` and set the service connection URLs. Install
dependencies and start the API plus the worker you want to use:

```sh
npm install
npm start
# BullMQ worker
npm run worker
# Or, instead, Kafka worker
npm run kafka-worker
```

The service creates its staging tables at startup. The upload directory must be
on persistent storage shared with the worker if the API and worker run on
different machines. Ensure that the volume has enough free space for incoming
files and that uploads are retained or cleaned up according to your deployment
policy.

## API

Upload a CSV through BullMQ as multipart form-data in the `file` field:

```sh
curl -F "file=@customers.csv" http://localhost:3000/api/imports
```

For Kafka, use the additional endpoint:

```sh
curl -F "file=@customers.csv" http://localhost:3000/api/imports/kafka
```

The Kafka endpoint lazily creates the configured topic (defaults to
`csv-imports`) and publishes the import ID and file path. Configure brokers,
topic, partitions, and replication factor with the `KAFKA_*` variables in
`.env.example`. The Kafka worker uses a consumer group and retries failed
imports before acknowledging the message.

The API responds with HTTP 202 and an import ID. Poll
`GET /api/imports/:id` for status and counts. A successful import has status
`completed`, or `completed_with_errors` when rows have a validation issue.
Retrieve those rows with `GET /api/imports/:id/errors?limit=100&offset=0`.
Rows are staged as JSONB, allowing arbitrary CSV headers. Rows with a different
number of values than the header are retained and marked with an error.

`MAX_FILE_SIZE_BYTES` defaults to 1 GiB. Upload limits, CSV headers, Redis,
Kafka and PostgreSQL availability, upload storage capacity, request timeout,
and worker concurrency should be configured for your deployment. The Kafka
message contains a local file path, not the file bytes. For multiple API/worker
hosts, use shared object storage or a shared persistent volume rather than
host-local disk.
