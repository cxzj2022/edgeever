import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createCloudflareStorageAdapter } from "./cloudflare-storage-adapter.ts";
import { createSelfHostedStorageAdapter } from "./self-hosted-storage-adapter.ts";
import { createTelegramBlobStore, TELEGRAM_BLOB_PART_BYTES } from "./telegram-blob-store.ts";

const MIGRATION_SQL = readFileSync(
  new URL("../../../migrations/0100_telegram_blob_store.sql", import.meta.url),
  "utf8",
);

const patternBytes = (length, seed = 0) => {
  const bytes = new Uint8Array(length);
  for (let index = 0; index < length; index += 1) bytes[index] = (index + seed) % 251;
  return bytes;
};

/** In-memory stand-in for the Telegram Bot API file endpoints. */
const createFakeTelegram = () => {
  const messages = new Map();
  const calls = { sendDocument: 0, getFile: 0, download: 0, deleteMessages: 0 };
  let nextMessageId = 1;
  let rateLimitNextSend = false;

  const json = (result, status = 200) => new Response(
    JSON.stringify(result),
    { status, headers: { "Content-Type": "application/json" } },
  );

  const fetchImpl = async (url, init = {}) => {
    const text = String(url);

    if (text.includes("/sendDocument")) {
      calls.sendDocument += 1;
      if (rateLimitNextSend) {
        rateLimitNextSend = false;
        return json(
          { ok: false, error_code: 429, description: "Too Many Requests", parameters: { retry_after: 0 } },
          429,
        );
      }
      const document = init.body.get("document");
      const bytes = new Uint8Array(await document.arrayBuffer());
      const messageId = nextMessageId;
      nextMessageId += 1;
      const fileId = `file-${messageId}`;
      messages.set(messageId, { bytes, fileId, fileUniqueId: `unique-${messageId}` });
      return json({
        ok: true,
        result: {
          message_id: messageId,
          document: { file_id: fileId, file_unique_id: `unique-${messageId}`, file_size: bytes.byteLength },
        },
      });
    }

    if (text.includes("/getFile")) {
      calls.getFile += 1;
      const { file_id: fileId } = JSON.parse(init.body);
      const entry = [...messages.values()].find((message) => message.fileId === fileId);
      if (!entry) return json({ ok: false, error_code: 400, description: "file not found" }, 400);
      return json({ ok: true, result: { file_id: fileId, file_path: `documents/${fileId}.bin` } });
    }

    if (text.includes("/file/bot")) {
      calls.download += 1;
      const fileId = /documents\/(file-\d+)\.bin/.exec(text)?.[1];
      const entry = [...messages.values()].find((message) => message.fileId === fileId);
      if (!entry) return new Response("not found", { status: 404 });
      return new Response(entry.bytes);
    }

    if (text.includes("/deleteMessages")) {
      calls.deleteMessages += 1;
      const { message_ids: messageIds } = JSON.parse(init.body);
      for (const messageId of messageIds) messages.delete(messageId);
      return json({ ok: true, result: true });
    }

    if (text.includes("/deleteMessage")) {
      const { message_id: messageId } = JSON.parse(init.body);
      messages.delete(messageId);
      return json({ ok: true, result: true });
    }

    throw new Error(`Unexpected Telegram request: ${text}`);
  };

  return {
    fetchImpl,
    messages,
    calls,
    rateLimitNextSend: () => { rateLimitNextSend = true; },
  };
};

const createStore = () => {
  const sqlite = new Database(":memory:");
  sqlite.exec(MIGRATION_SQL);
  const db = createSelfHostedStorageAdapter(sqlite, ".edgeever-unused-resources").db;
  const telegram = createFakeTelegram();
  const store = createTelegramBlobStore({
    botToken: "test-token",
    chatId: "-1001234567890",
    db,
    fetchImpl: telegram.fetchImpl,
  });
  return { store, telegram, db };
};

const readBody = async (object) => new Uint8Array(await new Response(object.body).arrayBuffer());

describe("telegram blob store", () => {
  test("round-trips a small object and reports metadata", async () => {
    const { store, telegram } = createStore();
    const payload = patternBytes(1024);

    await store.put("workspaces/ws1/image.webp", payload, {
      httpMetadata: { contentType: "image/webp", cacheControl: "private, max-age=3600" },
    });

    const object = await store.get("workspaces/ws1/image.webp");
    expect(object).not.toBeNull();
    expect(object.size).toBe(1024);
    expect(await readBody(object)).toEqual(payload);

    const headers = new Headers();
    object.writeHttpMetadata(headers);
    expect(headers.get("Content-Type")).toBe("image/webp");
    expect(headers.get("Cache-Control")).toBe("private, max-age=3600");
    expect(telegram.messages.size).toBe(1);
  });

  test("splits large objects into download-safe parts and serves ranges across parts", async () => {
    const { store, telegram } = createStore();
    const payload = patternBytes(TELEGRAM_BLOB_PART_BYTES * 2 + 12345, 7);

    await store.put("workspaces/ws1/archive.bin", payload);
    expect(telegram.messages.size).toBe(3);

    const full = await store.get("workspaces/ws1/archive.bin");
    expect(full.size).toBe(payload.byteLength);
    expect(await readBody(full)).toEqual(payload);

    const offset = TELEGRAM_BLOB_PART_BYTES - 100;
    const ranged = await store.get("workspaces/ws1/archive.bin", {
      range: { offset, length: 5000 },
    });
    expect(ranged.range).toEqual({ offset, length: 5000 });
    expect(ranged.size).toBe(payload.byteLength);
    expect(await readBody(ranged)).toEqual(payload.slice(offset, offset + 5000));
  });

  test("caches Telegram file paths between reads", async () => {
    const { store, telegram } = createStore();
    await store.put("workspaces/ws1/note.bin", patternBytes(64));

    await readBody(await store.get("workspaces/ws1/note.bin"));
    await readBody(await store.get("workspaces/ws1/note.bin"));

    expect(telegram.calls.getFile).toBe(1);
    expect(telegram.calls.download).toBe(2);
  });

  test("assembles multipart uploads uploaded out of order", async () => {
    const { store } = createStore();
    const upload = await store.createMultipartUpload("workspaces/ws1/video.mp4", {
      httpMetadata: { contentType: "video/mp4" },
    });
    const second = await upload.uploadPart(2, new Uint8Array([4, 5, 6]));
    const first = await upload.uploadPart(1, new Uint8Array([1, 2, 3]));
    await upload.complete([first, second]);

    const object = await store.get("workspaces/ws1/video.mp4");
    expect(await readBody(object)).toEqual(new Uint8Array([1, 2, 3, 4, 5, 6]));
  });

  test("resumes multipart uploads by id and aborts cleanly", async () => {
    const { store, telegram } = createStore();
    const upload = await store.createMultipartUpload("workspaces/ws1/draft.bin");
    await upload.uploadPart(1, new Uint8Array([9, 9]));

    const resumed = store.resumeMultipartUpload("workspaces/ws1/draft.bin", upload.uploadId);
    await resumed.abort();

    expect(telegram.messages.size).toBe(0);
    expect(await store.get("workspaces/ws1/draft.bin")).toBeNull();
  });

  test("overwrites replace old messages and delete removes everything", async () => {
    const { store, telegram } = createStore();
    await store.put("workspaces/ws1/file.bin", patternBytes(100, 1));
    await store.put("workspaces/ws1/file.bin", patternBytes(50, 2));

    expect(telegram.messages.size).toBe(1);
    expect(await readBody(await store.get("workspaces/ws1/file.bin"))).toEqual(patternBytes(50, 2));

    await store.delete("workspaces/ws1/file.bin");
    expect(telegram.messages.size).toBe(0);
    expect(await store.get("workspaces/ws1/file.bin")).toBeNull();
  });

  test("retries once after a Telegram 429 response", async () => {
    const { store, telegram } = createStore();
    telegram.rateLimitNextSend();

    await store.put("workspaces/ws1/retry.bin", patternBytes(32));

    expect(telegram.calls.sendDocument).toBe(2);
    expect(await readBody(await store.get("workspaces/ws1/retry.bin"))).toEqual(patternBytes(32));
  });

  test("returns null for missing objects", async () => {
    const { store } = createStore();
    expect(await store.get("workspaces/ws1/missing.bin")).toBeNull();
  });

  test("cloudflare adapter selects Telegram storage when secrets are present", () => {
    const sqlite = new Database(":memory:");
    sqlite.exec(MIGRATION_SQL);
    const db = createSelfHostedStorageAdapter(sqlite, ".edgeever-unused-resources").db;

    const adapter = createCloudflareStorageAdapter({
      DB: db,
      TG_BOT_TOKEN: "test-token",
      TG_CHAT_ID: "-1001234567890",
    });

    expect(adapter.diagnostics.resources).toBe("telegram");
    expect(adapter.resources).toBeDefined();
  });
});
