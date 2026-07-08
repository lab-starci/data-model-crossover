# Data Model Cross-Over

This repo compares the same product-and-review domain in three shapes:

| Model | Store | Shape | Expected strength |
| --- | --- | --- | --- |
| A embedded | MongoDB | `products_embedded` contains a `reviews[]` array with `reviewerName` copied into every review | Fast full product read |
| B referenced | MongoDB | `products_referenced` plus `reviews_referenced` keyed by `productId`; review docs still copy `reviewerName` | Middle ground: two indexed reads, no product document rewrite |
| C normalized | PostgreSQL | `products`, `reviewers`, `reviews` with `reviews.reviewer_id` FK | Fast rename through one reviewer row |

## Run

```bash
npm install
docker compose up -d
npm run build
npm run all
```

Useful commands:

```bash
npm run seed
npm run benchmark
npm run scan
npm run serve
```

The server exposes the required contracts:

```text
GET /:model/products/:id/with-reviews
PUT /:model/reviewers/:id/name
```

where `:model` is `embedded`, `referenced`, or `normalized`.

## Configuration

Environment variables:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `PRODUCT_COUNT` | `1000` | Number of products |
| `REVIEWER_COUNT` | `200` | Number of reviewers |
| `REVIEWS_PER_PRODUCT` | `20` | Reviews attached to each product |
| `HOT_REVIEWER_PRODUCTS` | same as `PRODUCT_COUNT` | Number of products that contain the hot reviewer |
| `READ_ITERATIONS` | `300` | Timed reads per model |
| `READ_CONCURRENCY` | `20` | Concurrent read workers |
| `RENAME_ITERATIONS` | `5` | Timed renames per model |

Connection variables:

```text
PG_CONNECTION=postgres://benchmark:benchmark@localhost:5432/benchmark
MONGO_CONNECTION=mongodb://benchmark:benchmark@localhost:27017/benchmark?authSource=admin
MONGO_DB=benchmark
PORT=3000
```

## Output Contract

`npm run benchmark` writes `artifacts/latest/summary.json`:

```json
{
  "fixture": {
    "productCount": 1000,
    "reviewerCount": 200,
    "reviewsPerProduct": 20,
    "hotReviewerProducts": 1000,
    "totalReviews": 20000
  },
  "models": [
    {
      "model": "embedded",
      "readLatencyMs": { "p50": 1.2, "p95": 2.9, "p99": 4.1 },
      "renameLatencyMs": { "p50": 80.2, "p95": 88.0, "p99": 90.4 },
      "renameWriteCount": {
        "documentsMatched": 1000,
        "documentsModified": 1000,
        "arrayElementsModified": 1000,
        "rowsMatched": 0,
        "rowsModified": 0
      },
      "readPlanFiles": ["artifacts/latest/plans/embedded-read.json"]
    }
  ],
  "crossover": {
    "readSavingsMs": 2.3,
    "renamePenaltyMs": 86.1,
    "embeddedNeedsReadsPerRename": 37.4,
    "verdict": "embedded wins only when reads per rename stay above this break-even point"
  }
}
```

Raw MongoDB `explain("executionStats")` and PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plans are stored under `artifacts/latest/plans/`.

## Verdict Template

After collecting numbers, write the final verdict by grounding every claim in a plan file or measured counter:

```text
For read-heavy catalogs, ship embedded while reviews/product <= X and reviewer renames are rarer than one per Y product reads. In this run, embedded read p99 beat normalized by A ms, but its rename touched B product documents and C array elements. Once hot reviewer fan-out reaches D, normalized wins because rename is one indexed UPDATE of reviewers while reads pay only the measured join cost.
```
