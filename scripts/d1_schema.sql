-- D1 schema for the preserved model catalogue.
-- Record shards live in R2 under gen/<tag>/. D1 keeps the searchable card
-- index and the pointer to the active generation.

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cards (
  id TEXT PRIMARY KEY,
  id_compact TEXT NOT NULL,
  card TEXT NOT NULL,
  author TEXT NOT NULL,
  name TEXT NOT NULL,
  task TEXT,
  format TEXT,
  license_id TEXT,
  license_use TEXT,
  params INTEGER,
  active_params INTEGER,
  size_bytes INTEGER,
  downloads INTEGER,
  seed INTEGER,
  rank INTEGER NOT NULL,
  magnet TEXT,
  infohash TEXT,
  magnet_revision TEXT,
  hf_backed INTEGER,
  base_model TEXT,
  has_magnet INTEGER NOT NULL,
  seeded INTEGER NOT NULL,
  source_unavailable INTEGER NOT NULL,
  terms_required INTEGER NOT NULL,
  updated_at TEXT,
  card_hash TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS cards_rank ON cards(rank);
CREATE INDEX IF NOT EXISTS cards_task ON cards(task);
CREATE INDEX IF NOT EXISTS cards_format ON cards(format);
CREATE INDEX IF NOT EXISTS cards_license ON cards(license_id);
CREATE INDEX IF NOT EXISTS cards_license_use ON cards(license_use);
CREATE INDEX IF NOT EXISTS cards_infohash ON cards(infohash);
CREATE INDEX IF NOT EXISTS cards_base_model ON cards(base_model);

-- Substring search over ids (q) and punctuation-free ids (maker).
-- Contentless: rows are maintained by the publisher, keyed by cards.rowid.
CREATE VIRTUAL TABLE IF NOT EXISTS cards_fts USING fts5(
  id,
  id_compact,
  content='',
  contentless_delete=1,
  tokenize='trigram'
);

CREATE TABLE IF NOT EXISTS shards (
  prefix TEXT PRIMARY KEY,
  sha256 TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  records INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS licenses (
  id TEXT PRIMARY KEY,
  class TEXT,
  use TEXT,
  terms TEXT
);

CREATE TABLE IF NOT EXISTS repo_licenses (
  id TEXT PRIMARY KEY,
  license TEXT NOT NULL
);

-- Raw captured licence endpoints, served unchanged by /models/api/licenses
-- and /models/api/repo-policy.
CREATE TABLE IF NOT EXISTS support (
  key TEXT PRIMARY KEY,
  json TEXT NOT NULL
);
