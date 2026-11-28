-- Telegram-backed blob storage manifest.
--
-- Used only when the Cloudflare deployment stores attachment bytes in a
-- private Telegram channel instead of R2 (see telegram-blob-store.ts).
-- Each object is split into parts; every part is one Telegram document
-- message. These tables map object keys to those messages so reads,
-- range requests, overwrites and deletes can be served without R2.
-- Deployments that keep R2 simply leave the tables empty.

CREATE TABLE IF NOT EXISTS telegram_blob_objects (
  object_key TEXT PRIMARY KEY,
  byte_size INTEGER NOT NULL,
  content_type TEXT,
  cache_control TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_blob_parts (
  object_key TEXT NOT NULL,
  part_number INTEGER NOT NULL,
  chat_id TEXT NOT NULL,
  message_id INTEGER NOT NULL,
  file_id TEXT NOT NULL,
  file_unique_id TEXT NOT NULL,
  byte_size INTEGER NOT NULL,
  sha256 TEXT,
  file_path TEXT,
  file_path_expires_at INTEGER,
  created_at TEXT NOT NULL,
  PRIMARY KEY (object_key, part_number)
);

CREATE TABLE IF NOT EXISTS telegram_blob_uploads (
  upload_id TEXT PRIMARY KEY,
  object_key TEXT NOT NULL,
  content_type TEXT,
  cache_control TEXT,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_blob_upload_parts (
  upload_id TEXT NOT NULL,
  part_number INTEGER NOT NULL,
  chat_id TEXT NOT NULL,
  message_id INTEGER NOT NULL,
  file_id TEXT NOT NULL,
  file_unique_id TEXT NOT NULL,
  byte_size INTEGER NOT NULL,
  sha256 TEXT,
  created_at TEXT NOT NULL,
  PRIMARY KEY (upload_id, part_number)
);
