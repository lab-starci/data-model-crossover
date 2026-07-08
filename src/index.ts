import express from "express";
import { mkdir, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { MongoClient } from "mongodb";
import type { Collection, Document } from "mongodb";
import { Client as PgClient } from "pg";

type ModelName = "embedded" | "referenced" | "normalized";

type FixtureConfig = {
  productCount: number;
  reviewerCount: number;
  reviewsPerProduct: number;
  hotReviewerProducts: number;
  seed: number;
};

type Product = {
  id: string;
  name: string;
  sku: string;
  category: string;
};

type Reviewer = {
  id: string;
  name: string;
};

type Review = {
  id: string;
  productId: string;
  reviewerId: string;
  reviewerName: string;
  rating: number;
  body: string;
  createdAt: string;
};

type EmbeddedProductDocument = Product & {
  _id: string;
  reviews: Review[];
};

type ReferencedProductDocument = Product & {
  _id: string;
};

type ReferencedReviewDocument = Review & {
  _id: string;
};

type Fixture = FixtureConfig & {
  products: Product[];
  reviewers: Reviewer[];
  reviews: Review[];
  hotReviewerId: string;
  readProductId: string;
};

type ProductWithReviews = {
  model: ModelName;
  product: Product;
  reviews: Review[];
  reviewCount: number;
};

type WriteCount = {
  documentsMatched: number;
  documentsModified: number;
  arrayElementsModified: number;
  rowsMatched: number;
  rowsModified: number;
};

type RenameResult = {
  model: ModelName;
  reviewerId: string;
  newName: string;
  latencyMs: number;
  writeCount: WriteCount;
};

type LatencyStats = {
  p50: number;
  p95: number;
  p99: number;
  min: number;
  max: number;
};

type ModelSummary = {
  model: ModelName;
  readLatencyMs: LatencyStats;
  renameLatencyMs: LatencyStats;
  renameWriteCount: WriteCount;
  readPlanFiles: string[];
  postRenameVerified: boolean;
};

const ROOT = path.resolve(__dirname, "..");
const ARTIFACTS_DIR = path.join(ROOT, "artifacts", "latest");
const PLANS_DIR = path.join(ARTIFACTS_DIR, "plans");
const PG_CONNECTION = process.env.PG_CONNECTION ?? "postgres://benchmark:benchmark@localhost:5432/benchmark";
const MONGO_CONNECTION =
  process.env.MONGO_CONNECTION ?? "mongodb://benchmark:benchmark@localhost:27017/benchmark?authSource=admin";
const MONGO_DB = process.env.MONGO_DB ?? "benchmark";
const DEFAULT_CONFIG: FixtureConfig = {
  productCount: numberFromEnv("PRODUCT_COUNT", 1000),
  reviewerCount: numberFromEnv("REVIEWER_COUNT", 200),
  reviewsPerProduct: numberFromEnv("REVIEWS_PER_PRODUCT", 20),
  hotReviewerProducts: numberFromEnv("HOT_REVIEWER_PRODUCTS", numberFromEnv("PRODUCT_COUNT", 1000)),
  seed: numberFromEnv("SEED", 20260708)
};

function numberFromEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (!raw) {
    return fallback;
  }
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function createRng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function makeId(prefix: string, value: number, width = 6): string {
  return `${prefix}-${String(value).padStart(width, "0")}`;
}

function createFixture(input: Partial<FixtureConfig> = {}): Fixture {
  const config = {
    ...DEFAULT_CONFIG,
    ...input
  };
  config.hotReviewerProducts = Math.min(config.hotReviewerProducts, config.productCount);
  if (config.reviewerCount < 2) {
    throw new Error("REVIEWER_COUNT must be at least 2");
  }
  if (config.reviewsPerProduct < 1) {
    throw new Error("REVIEWS_PER_PRODUCT must be at least 1");
  }

  const rng = createRng(config.seed);
  const categories = ["laptops", "phones", "audio", "cameras", "gaming", "storage"];
  const products = Array.from({ length: config.productCount }, (_, index): Product => ({
    id: makeId("prod", index + 1),
    name: `Product ${index + 1}`,
    sku: `SKU-${String(index + 1).padStart(8, "0")}`,
    category: categories[index % categories.length]
  }));
  const reviewers = Array.from({ length: config.reviewerCount }, (_, index): Reviewer => ({
    id: makeId("reviewer", index + 1, 5),
    name: index === 0 ? "Hot Reviewer" : `Reviewer ${index + 1}`
  }));

  const reviews: Review[] = [];
  for (let productIndex = 0; productIndex < products.length; productIndex += 1) {
    const product = products[productIndex];
    for (let reviewIndex = 0; reviewIndex < config.reviewsPerProduct; reviewIndex += 1) {
      const reviewerIndex =
        reviewIndex === 0 && productIndex < config.hotReviewerProducts
          ? 0
          : 1 + Math.floor(rng() * (config.reviewerCount - 1));
      const reviewer = reviewers[reviewerIndex];
      const reviewNumber = productIndex * config.reviewsPerProduct + reviewIndex + 1;
      reviews.push({
        id: makeId("review", reviewNumber, 8),
        productId: product.id,
        reviewerId: reviewer.id,
        reviewerName: reviewer.name,
        rating: 1 + Math.floor(rng() * 5),
        body: `Review ${reviewNumber} for ${product.id}`,
        createdAt: new Date(Date.UTC(2026, 0, 1) + reviewNumber * 60000).toISOString()
      });
    }
  }

  return {
    ...config,
    products,
    reviewers,
    reviews,
    hotReviewerId: reviewers[0].id,
    readProductId: products[Math.floor(products.length / 2)].id
  };
}

async function withPg<T>(fn: (client: PgClient) => Promise<T>): Promise<T> {
  const client = new PgClient({ connectionString: PG_CONNECTION });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end();
  }
}

async function withMongo<T>(fn: (client: MongoClient) => Promise<T>): Promise<T> {
  const client = new MongoClient(MONGO_CONNECTION);
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.close();
  }
}

function chunk<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let index = 0; index < items.length; index += size) {
    chunks.push(items.slice(index, index + size));
  }
  return chunks;
}

async function seedMongo(client: MongoClient, fixture: Fixture): Promise<void> {
  const db = client.db(MONGO_DB);
  await Promise.all(
    ["products_embedded", "products_referenced", "reviews_referenced"].map((name) =>
      db.collection(name).drop().catch(() => undefined)
    )
  );

  const reviewsByProduct = new Map<string, Review[]>();
  for (const review of fixture.reviews) {
    const reviews = reviewsByProduct.get(review.productId) ?? [];
    reviews.push(review);
    reviewsByProduct.set(review.productId, reviews);
  }

  await db.collection<EmbeddedProductDocument>("products_embedded").insertMany(
    fixture.products.map((product) => ({
      _id: product.id,
      ...product,
      reviews: reviewsByProduct.get(product.id) ?? []
    }))
  );
  await db.collection<ReferencedProductDocument>("products_referenced").insertMany(
    fixture.products.map((product) => ({
      _id: product.id,
      ...product
    }))
  );
  await db.collection<ReferencedReviewDocument>("reviews_referenced").insertMany(
    fixture.reviews.map((review) => ({
      _id: review.id,
      ...review
    })),
    { ordered: false }
  );

  await db
    .collection<EmbeddedProductDocument>("products_embedded")
    .createIndex({ "reviews.reviewerId": 1 }, { name: "idx_embedded_reviewer" });
  await db.collection<ReferencedReviewDocument>("reviews_referenced").createIndex({ productId: 1 }, { name: "idx_referenced_product" });
  await db
    .collection<ReferencedReviewDocument>("reviews_referenced")
    .createIndex({ reviewerId: 1 }, { name: "idx_referenced_reviewer" });
}

async function seedPostgres(client: PgClient, fixture: Fixture): Promise<void> {
  await client.query("DROP TABLE IF EXISTS reviews");
  await client.query("DROP TABLE IF EXISTS products");
  await client.query("DROP TABLE IF EXISTS reviewers");
  await client.query(`
    CREATE TABLE products (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      sku TEXT NOT NULL,
      category TEXT NOT NULL
    )
  `);
  await client.query(`
    CREATE TABLE reviewers (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL
    )
  `);
  await client.query(`
    CREATE TABLE reviews (
      id TEXT PRIMARY KEY,
      product_id TEXT NOT NULL REFERENCES products(id),
      reviewer_id TEXT NOT NULL REFERENCES reviewers(id),
      rating INTEGER NOT NULL,
      body TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL
    )
  `);

  for (const productBatch of chunk(fixture.products, 1000)) {
    const values: unknown[] = [];
    const placeholders = productBatch.map((product, index) => {
      const offset = index * 4;
      values.push(product.id, product.name, product.sku, product.category);
      return `($${offset + 1}, $${offset + 2}, $${offset + 3}, $${offset + 4})`;
    });
    await client.query(`INSERT INTO products (id, name, sku, category) VALUES ${placeholders.join(", ")}`, values);
  }

  for (const reviewerBatch of chunk(fixture.reviewers, 1000)) {
    const values: unknown[] = [];
    const placeholders = reviewerBatch.map((reviewer, index) => {
      const offset = index * 2;
      values.push(reviewer.id, reviewer.name);
      return `($${offset + 1}, $${offset + 2})`;
    });
    await client.query(`INSERT INTO reviewers (id, name) VALUES ${placeholders.join(", ")}`, values);
  }

  for (const reviewBatch of chunk(fixture.reviews, 1000)) {
    const values: unknown[] = [];
    const placeholders = reviewBatch.map((review, index) => {
      const offset = index * 6;
      values.push(review.id, review.productId, review.reviewerId, review.rating, review.body, review.createdAt);
      return `($${offset + 1}, $${offset + 2}, $${offset + 3}, $${offset + 4}, $${offset + 5}, $${offset + 6})`;
    });
    await client.query(
      `INSERT INTO reviews (id, product_id, reviewer_id, rating, body, created_at) VALUES ${placeholders.join(", ")}`,
      values
    );
  }

  await client.query("CREATE INDEX idx_reviews_product_id ON reviews(product_id)");
  await client.query("CREATE INDEX idx_reviews_reviewer_id ON reviews(reviewer_id)");
  await client.query("ANALYZE products");
  await client.query("ANALYZE reviewers");
  await client.query("ANALYZE reviews");
}

async function seed(fixture = createFixture()): Promise<Fixture> {
  await withMongo((client) => seedMongo(client, fixture));
  await withPg((client) => seedPostgres(client, fixture));
  await assertCounts(fixture);
  return fixture;
}

async function assertCounts(fixture: Fixture): Promise<void> {
  const mongoCounts = await withMongo(async (client) => {
    const db = client.db(MONGO_DB);
    return {
      embeddedProducts: await db.collection("products_embedded").countDocuments(),
      referencedProducts: await db.collection("products_referenced").countDocuments(),
      referencedReviews: await db.collection("reviews_referenced").countDocuments()
    };
  });
  const pgCounts = await withPg(async (client) => {
    const products = await client.query<{ count: string }>("SELECT count(*)::text AS count FROM products");
    const reviewers = await client.query<{ count: string }>("SELECT count(*)::text AS count FROM reviewers");
    const reviews = await client.query<{ count: string }>("SELECT count(*)::text AS count FROM reviews");
    return {
      products: Number(products.rows[0].count),
      reviewers: Number(reviewers.rows[0].count),
      reviews: Number(reviews.rows[0].count)
    };
  });

  if (
    mongoCounts.embeddedProducts !== fixture.products.length ||
    mongoCounts.referencedProducts !== fixture.products.length ||
    mongoCounts.referencedReviews !== fixture.reviews.length ||
    pgCounts.products !== fixture.products.length ||
    pgCounts.reviewers !== fixture.reviewers.length ||
    pgCounts.reviews !== fixture.reviews.length
  ) {
    throw new Error(`Seed count mismatch: ${JSON.stringify({ mongoCounts, pgCounts })}`);
  }
}

function toProduct(row: Document): Product {
  return {
    id: String(row.id),
    name: String(row.name),
    sku: String(row.sku),
    category: String(row.category)
  };
}

async function readEmbedded(db: MongoClient, productId: string): Promise<ProductWithReviews> {
  const row = await db.db(MONGO_DB).collection<EmbeddedProductDocument>("products_embedded").findOne({ _id: productId });
  if (!row) {
    throw new Error(`Product not found: ${productId}`);
  }
  const reviews = (row.reviews ?? []) as Review[];
  return {
    model: "embedded",
    product: toProduct(row),
    reviews,
    reviewCount: reviews.length
  };
}

async function readReferenced(db: MongoClient, productId: string): Promise<ProductWithReviews> {
  const database = db.db(MONGO_DB);
  const product = await database.collection<ReferencedProductDocument>("products_referenced").findOne({ _id: productId });
  if (!product) {
    throw new Error(`Product not found: ${productId}`);
  }
  const reviews = (await database.collection<ReferencedReviewDocument>("reviews_referenced").find({ productId }).sort({ id: 1 }).toArray()).map(
    ({ id, productId: reviewProductId, reviewerId, reviewerName, rating, body, createdAt }) => ({
      id,
      productId: reviewProductId,
      reviewerId,
      reviewerName,
      rating,
      body,
      createdAt
    })
  );
  return {
    model: "referenced",
    product: toProduct(product),
    reviews,
    reviewCount: reviews.length
  };
}

async function readNormalized(client: PgClient, productId: string): Promise<ProductWithReviews> {
  const result = await client.query<{
    product_id: string;
    product_name: string;
    sku: string;
    category: string;
    review_id: string;
    reviewer_id: string;
    reviewer_name: string;
    rating: number;
    body: string;
    created_at: Date;
  }>(
    `
      SELECT
        p.id AS product_id,
        p.name AS product_name,
        p.sku,
        p.category,
        r.id AS review_id,
        r.reviewer_id,
        rv.name AS reviewer_name,
        r.rating,
        r.body,
        r.created_at
      FROM products p
      JOIN reviews r ON r.product_id = p.id
      JOIN reviewers rv ON rv.id = r.reviewer_id
      WHERE p.id = $1
      ORDER BY r.id
    `,
    [productId]
  );
  if (result.rows.length === 0) {
    throw new Error(`Product not found or has no reviews: ${productId}`);
  }

  const first = result.rows[0];
  return {
    model: "normalized",
    product: {
      id: first.product_id,
      name: first.product_name,
      sku: first.sku,
      category: first.category
    },
    reviews: result.rows.map((row) => ({
      id: row.review_id,
      productId: row.product_id,
      reviewerId: row.reviewer_id,
      reviewerName: row.reviewer_name,
      rating: row.rating,
      body: row.body,
      createdAt: row.created_at.toISOString()
    })),
    reviewCount: result.rows.length
  };
}

async function renameEmbedded(db: MongoClient, reviewerId: string, newName: string): Promise<RenameResult> {
  const collection = db.db(MONGO_DB).collection<EmbeddedProductDocument>("products_embedded");
  const touched = await collection
    .aggregate<{ elements: number }>([
      { $match: { "reviews.reviewerId": reviewerId } },
      {
        $project: {
          elements: {
            $size: {
              $filter: {
                input: "$reviews",
                as: "review",
                cond: { $eq: ["$$review.reviewerId", reviewerId] }
              }
            }
          }
        }
      }
    ])
    .toArray();
  const arrayElementsModified = touched.reduce((sum, row) => sum + row.elements, 0);
  const start = performance.now();
  const result = await collection.updateMany(
    { "reviews.reviewerId": reviewerId },
    { $set: { "reviews.$[review].reviewerName": newName } },
    { arrayFilters: [{ "review.reviewerId": reviewerId }] }
  );
  return {
    model: "embedded",
    reviewerId,
    newName,
    latencyMs: performance.now() - start,
    writeCount: {
      documentsMatched: result.matchedCount,
      documentsModified: result.modifiedCount,
      arrayElementsModified,
      rowsMatched: 0,
      rowsModified: 0
    }
  };
}

async function renameReferenced(db: MongoClient, reviewerId: string, newName: string): Promise<RenameResult> {
  const collection = db.db(MONGO_DB).collection<ReferencedReviewDocument>("reviews_referenced");
  const arrayElementsModified = await collection.countDocuments({ reviewerId });
  const start = performance.now();
  const result = await collection.updateMany({ reviewerId }, { $set: { reviewerName: newName } });
  return {
    model: "referenced",
    reviewerId,
    newName,
    latencyMs: performance.now() - start,
    writeCount: {
      documentsMatched: result.matchedCount,
      documentsModified: result.modifiedCount,
      arrayElementsModified,
      rowsMatched: 0,
      rowsModified: 0
    }
  };
}

async function renameNormalized(client: PgClient, reviewerId: string, newName: string): Promise<RenameResult> {
  const start = performance.now();
  const result = await client.query("UPDATE reviewers SET name = $1 WHERE id = $2", [newName, reviewerId]);
  return {
    model: "normalized",
    reviewerId,
    newName,
    latencyMs: performance.now() - start,
    writeCount: {
      documentsMatched: 0,
      documentsModified: 0,
      arrayElementsModified: 0,
      rowsMatched: result.rowCount ?? 0,
      rowsModified: result.rowCount ?? 0
    }
  };
}

async function readByModel(model: ModelName, productId: string): Promise<ProductWithReviews> {
  if (model === "normalized") {
    return withPg((client) => readNormalized(client, productId));
  }
  return withMongo((client) => (model === "embedded" ? readEmbedded(client, productId) : readReferenced(client, productId)));
}

async function renameByModel(model: ModelName, reviewerId: string, newName: string): Promise<RenameResult> {
  if (model === "normalized") {
    return withPg((client) => renameNormalized(client, reviewerId, newName));
  }
  return withMongo((client) =>
    model === "embedded" ? renameEmbedded(client, reviewerId, newName) : renameReferenced(client, reviewerId, newName)
  );
}

async function explainMongoRead(client: MongoClient, model: "embedded" | "referenced", productId: string): Promise<unknown> {
  const database = client.db(MONGO_DB);
  if (model === "embedded") {
    return database.collection<EmbeddedProductDocument>("products_embedded").find({ _id: productId }).explain("executionStats");
  }
  return {
    product: await database.collection<ReferencedProductDocument>("products_referenced").find({ _id: productId }).explain("executionStats"),
    reviews: await database
      .collection<ReferencedReviewDocument>("reviews_referenced")
      .find({ productId })
      .sort({ id: 1 })
      .explain("executionStats")
  };
}

async function explainNormalizedRead(client: PgClient, productId: string): Promise<unknown> {
  const result = await client.query(
    `
      EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
      SELECT p.id, p.name, p.sku, p.category, r.id, r.rating, r.body, rv.name AS reviewer_name
      FROM products p
      JOIN reviews r ON r.product_id = p.id
      JOIN reviewers rv ON rv.id = r.reviewer_id
      WHERE p.id = $1
      ORDER BY r.id
    `,
    [productId]
  );
  return result.rows[0]["QUERY PLAN"];
}

async function writeJson(filePath: string, value: unknown): Promise<string> {
  await mkdir(path.dirname(filePath), { recursive: true });
  await writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  return path.relative(ROOT, filePath).replace(/\\/g, "/");
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) {
    return 0;
  }
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

function latencyStats(values: number[]): LatencyStats {
  const sorted = [...values].sort((left, right) => left - right);
  return {
    p50: round(percentile(sorted, 50)),
    p95: round(percentile(sorted, 95)),
    p99: round(percentile(sorted, 99)),
    min: round(sorted[0] ?? 0),
    max: round(sorted[sorted.length - 1] ?? 0)
  };
}

function round(value: number): number {
  return Math.round(value * 1000) / 1000;
}

async function measureConcurrent(iterations: number, concurrency: number, fn: () => Promise<unknown>): Promise<LatencyStats> {
  const durations: number[] = [];
  let next = 0;
  const workerCount = Math.min(concurrency, iterations);
  await Promise.all(
    Array.from({ length: workerCount }, async () => {
      while (next < iterations) {
        next += 1;
        const start = performance.now();
        await fn();
        durations.push(performance.now() - start);
      }
    })
  );
  return latencyStats(durations);
}

async function benchmarkModel(model: ModelName, fixture: Fixture): Promise<ModelSummary> {
  const readIterations = numberFromEnv("READ_ITERATIONS", 300);
  const readConcurrency = numberFromEnv("READ_CONCURRENCY", 20);
  const renameIterations = numberFromEnv("RENAME_ITERATIONS", 5);
  const productId = fixture.readProductId;
  const reviewerId = fixture.hotReviewerId;

  await readByModel(model, productId);
  const readLatencyMs = await measureConcurrent(readIterations, readConcurrency, () => readByModel(model, productId));

  const plans: string[] = [];
  if (model === "normalized") {
    const plan = await withPg((client) => explainNormalizedRead(client, productId));
    plans.push(await writeJson(path.join(PLANS_DIR, "normalized-read.json"), plan));
  } else {
    const plan = await withMongo((client) => explainMongoRead(client, model, productId));
    plans.push(await writeJson(path.join(PLANS_DIR, `${model}-read.json`), plan));
  }

  const renameResults: RenameResult[] = [];
  for (let index = 0; index < renameIterations; index += 1) {
    renameResults.push(await renameByModel(model, reviewerId, `Renamed Reviewer ${index + 1}`));
  }

  const finalName = `Final ${model} Reviewer`;
  const finalRename = await renameByModel(model, reviewerId, finalName);
  const postRename = await readByModel(model, "prod-000001");
  const postRenameVerified = postRename.reviews.some(
    (review) => review.reviewerId === reviewerId && review.reviewerName === finalName
  );

  return {
    model,
    readLatencyMs,
    renameLatencyMs: latencyStats(renameResults.map((result) => result.latencyMs)),
    renameWriteCount: finalRename.writeCount,
    readPlanFiles: plans,
    postRenameVerified
  };
}

function summarizeCrossover(models: ModelSummary[]): Record<string, unknown> {
  const embedded = models.find((model) => model.model === "embedded");
  const normalized = models.find((model) => model.model === "normalized");
  if (!embedded || !normalized) {
    return {};
  }

  const readSavingsMs = normalized.readLatencyMs.p99 - embedded.readLatencyMs.p99;
  const renamePenaltyMs = embedded.renameLatencyMs.p99 - normalized.renameLatencyMs.p99;
  const embeddedNeedsReadsPerRename = readSavingsMs > 0 ? renamePenaltyMs / readSavingsMs : Number.POSITIVE_INFINITY;
  return {
    readSavingsMs: round(readSavingsMs),
    renamePenaltyMs: round(renamePenaltyMs),
    embeddedNeedsReadsPerRename: Number.isFinite(embeddedNeedsReadsPerRename)
      ? round(embeddedNeedsReadsPerRename)
      : "no read advantage measured",
    verdict:
      readSavingsMs > 0 && renamePenaltyMs > 0
        ? "embedded wins only when reads per rename stay above this break-even point; normalized wins below it"
        : "this run did not measure the expected embedded-read / normalized-rename split, inspect raw plans and rerun with a larger fixture"
  };
}

async function benchmark(fixture = createFixture()): Promise<Record<string, unknown>> {
  await rm(ARTIFACTS_DIR, { recursive: true, force: true });
  await mkdir(PLANS_DIR, { recursive: true });

  const models: ModelSummary[] = [];
  for (const model of ["embedded", "referenced", "normalized"] as const) {
    models.push(await benchmarkModel(model, fixture));
  }

  const summary = {
    fixture: {
      productCount: fixture.productCount,
      reviewerCount: fixture.reviewerCount,
      reviewsPerProduct: fixture.reviewsPerProduct,
      hotReviewerProducts: fixture.hotReviewerProducts,
      totalReviews: fixture.reviews.length,
      readProductId: fixture.readProductId,
      hotReviewerId: fixture.hotReviewerId
    },
    models,
    crossover: summarizeCrossover(models)
  };
  await writeJson(path.join(ARTIFACTS_DIR, "summary.json"), summary);
  console.table(
    models.map((model) => ({
      model: model.model,
      readP99: model.readLatencyMs.p99,
      renameP99: model.renameLatencyMs.p99,
      docsModified: model.renameWriteCount.documentsModified,
      arrayElements: model.renameWriteCount.arrayElementsModified,
      rowsModified: model.renameWriteCount.rowsModified,
      verified: model.postRenameVerified
    }))
  );
  console.log(JSON.stringify(summary.crossover, null, 2));
  return summary;
}

async function scan(): Promise<void> {
  const reviewCounts = (process.env.SCAN_REVIEWS ?? "1,5,20,50")
    .split(",")
    .map((value) => Number(value.trim()))
    .filter((value) => Number.isFinite(value) && value > 0);
  const rows: unknown[] = [];

  for (const reviewsPerProduct of reviewCounts) {
    const fixture = createFixture({ reviewsPerProduct });
    await seed(fixture);
    const summary = await benchmark(fixture);
    rows.push({
      reviewsPerProduct,
      fixture: summary.fixture,
      crossover: summary.crossover
    });
  }

  await writeJson(path.join(ROOT, "artifacts", "scan-summary.json"), rows);
  console.table(rows);
}

function createApp(): express.Express {
  const app = express();
  app.use(express.json());
  app.get("/:model/products/:id/with-reviews", async (request, response, next) => {
    try {
      const model = parseModel(request.params.model);
      response.json(await readByModel(model, request.params.id));
    } catch (error) {
      next(error);
    }
  });
  app.put("/:model/reviewers/:id/name", async (request, response, next) => {
    try {
      const model = parseModel(request.params.model);
      const newName = typeof request.body.name === "string" ? request.body.name : "Renamed Reviewer";
      response.json(await renameByModel(model, request.params.id, newName));
    } catch (error) {
      next(error);
    }
  });
  app.use((error: Error, _request: express.Request, response: express.Response, _next: express.NextFunction) => {
    response.status(500).json({ error: error.message });
  });
  return app;
}

function parseModel(value: string): ModelName {
  if (value === "embedded" || value === "referenced" || value === "normalized") {
    return value;
  }
  throw new Error(`Unknown model ${value}`);
}

async function serve(): Promise<void> {
  const port = numberFromEnv("PORT", 3000);
  const app = createApp();
  app.listen(port, () => {
    console.log(`Listening on http://localhost:${port}`);
  });
}

async function main(): Promise<void> {
  const command = process.argv[2] ?? "help";
  if (command === "seed") {
    const fixture = await seed();
    console.log(
      `Seeded ${fixture.products.length} products, ${fixture.reviewers.length} reviewers, ${fixture.reviews.length} reviews per model`
    );
    return;
  }
  if (command === "benchmark") {
    await benchmark();
    return;
  }
  if (command === "scan") {
    await scan();
    return;
  }
  if (command === "serve") {
    await serve();
    return;
  }
  if (command === "all") {
    const fixture = await seed();
    await benchmark(fixture);
    return;
  }
  console.log("Usage: npm run seed | npm run benchmark | npm run scan | npm run serve | npm run all");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
