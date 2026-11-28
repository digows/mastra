Title: [FEATURE] Native observability storage in @mastra/elasticsearch

## Problem Statement

Elasticsearch users can already store vectors, memory, workflow snapshots, and
scores. Native Mastra observability requires a separate backend.

## Proposed Solution

Applications using `ElasticSearchStore` can persist native Mastra traces, spans,
logs, metrics, scores, and feedback in Elasticsearch through
`MastraStorageExporter`. The adapter implements the read and aggregation APIs
used by Studio, with capability discovery and feature-gated delta polling.

The implementation adds typed filters, native Elasticsearch aggregations,
parent/child trace error filtering, update and deletion behavior, and a store-wide
`indexPrefix` for application/environment isolation. Existing index names remain
the default. Documentation and a minor changeset describe the public behavior.

## Example Use Case

```ts
import { Mastra } from '@mastra/core';
import { ElasticSearchStore } from '@mastra/elasticsearch';
import { MastraStorageExporter, Observability } from '@mastra/observability';

const storage = new ElasticSearchStore({
  id: 'storage',
  url: process.env.ELASTICSEARCH_URL!,
  indexPrefix: 'staging_',
});

const mastra = new Mastra({
  storage,
  observability: new Observability({
    configs: {
      default: {
        serviceName: 'support',
        exporters: [new MastraStorageExporter()],
      },
    },
  }),
});
```

Percentiles and distinct counts use Elasticsearch's approximate algorithms.
Deep offset pagination rejects requests beyond 10,000 results; complete trace
reads use cursor pages. Delta cursors fence and republish late live writers.
Recovery after a process crash during late publication requires retrying the
batch; redelivery is possible and abandoned lease IDs are retained for 24 hours.
This is not a transaction or exactly-once delivery guarantee. Query capabilities
that are not implemented remain unadvertised.

## Additional Context

Follow-up to the observability domain requested in #21757. The initial storage
adapter landed separately; this adds that domain to the existing package.

## Component

Observability, Studio, Elasticsearch storage

## Validation

On Node 26.8.1 against an isolated Elasticsearch 9.4.3 ARM64 service:

- `pnpm exec vitest run --reporter verbose` from `stores/elasticsearch`:
  666 passed, 0 failed, 514 skipped; includes both shared storage suites and
  regressions for concurrent and expired delta writers, feedback replacement,
  and deduplication of delayed feedback creates.
- `pnpm exec tsc --noEmit -p tsconfig.json`: passed.
- `pnpm exec oxlint --type-aware src`: passed.
- `pnpm exec oxfmt --check stores/elasticsearch/src`: passed from the root.
- Scoped Turbo build: 16 successful tasks; no root-wide test/build command.
- Installed tarball outside the monorepo with released core/server 1.86.0,
  observability 1.24.3, Hono adapter 1.7.28, and client-js 1.62.0: real workflow
  telemetry through the native exporter, HTTP reads/writes used by Studio,
  ESM/CommonJS store construction, and prefix isolation passed.
- Browser rendering, Studio delta live views, load, and production use were
  not exercised. The existing skipped cases are included in the totals above.

## Verification

- [x] I searched existing issues for duplicates.
- [x] The proposal includes the public API, implementation scope, and validation.
