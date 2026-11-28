import type {
  BlobMultipartUploadAdapter,
  BlobObjectAdapter,
  BlobStoreAdapter,
  BlobUploadedPart,
  DatabaseAdapter,
} from "./storage-contract";

/**
 * Telegram-backed blob store.
 *
 * Attachment bytes live as document messages in one private Telegram
 * channel; D1 keeps the manifest that maps object keys to those messages
 * (see migrations/0100_telegram_blob_store.sql). This lets a Cloudflare
 * deployment run without an R2 bucket or a payment method.
 *
 * Bot API limits shape the design: uploads accept up to 50 MB per file
 * but downloads only up to 20 MB, so every stored part stays at or below
 * 8 MiB (the application's multipart part size) and reads fetch whole
 * parts, slicing ranges locally. The bot token never leaves the Worker:
 * clients only ever talk to EdgeEver routes.
 */

export const TELEGRAM_BLOB_PART_BYTES = 8 * 1024 * 1024;
const TELEGRAM_MAX_PART_BYTES = 19 * 1024 * 1024;
const FILE_PATH_CACHE_MS = 45 * 60 * 1000;
const MAX_RATE_LIMIT_RETRIES = 5;

export type TelegramBlobStoreConfig = {
  botToken: string;
  chatId: string;
  db: DatabaseAdapter;
  fetchImpl?: typeof fetch;
};

type TelegramPartRow = {
  part_number: number;
  chat_id: string;
  message_id: number;
  file_id: string;
  file_unique_id: string;
  byte_size: number;
  sha256: string | null;
  file_path: string | null;
  file_path_expires_at: number | null;
};

type TelegramObjectRow = {
  byte_size: number;
  content_type: string | null;
  cache_control: string | null;
};

type UploadedPartInfo = {
  partNumber: number;
  chatId: string;
  messageId: number;
  fileId: string;
  fileUniqueId: string;
  byteSize: number;
  sha256: string;
};

type BlobHttpMetadata = {
  contentType?: string;
  cacheControl?: string;
};

const parseHttpMetadata = (options: unknown): BlobHttpMetadata => {
  const metadata = (options as { httpMetadata?: Record<string, unknown> } | undefined)?.httpMetadata;
  return {
    contentType: typeof metadata?.contentType === "string" ? metadata.contentType : undefined,
    cacheControl: typeof metadata?.cacheControl === "string" ? metadata.cacheControl : undefined,
  };
};

const sha256Hex = async (bytes: Uint8Array): Promise<string> => {
  const digest = await crypto.subtle.digest("SHA-256", bytes as BufferSource);
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
};

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const readStreamBytes = async (stream: ReadableStream<Uint8Array>): Promise<Uint8Array> => {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (value && value.byteLength > 0) {
      chunks.push(value);
      total += value.byteLength;
    }
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
};

const toBytes = async (value: unknown): Promise<Uint8Array> => {
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof Blob) return new Uint8Array(await value.arrayBuffer());
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (value instanceof ReadableStream) return readStreamBytes(value as ReadableStream<Uint8Array>);
  throw new Error("Unsupported Telegram resource payload");
};

/** Yields the payload in parts of at most TELEGRAM_BLOB_PART_BYTES. */
async function* payloadParts(value: unknown): AsyncGenerator<Uint8Array> {
  if (value instanceof ReadableStream) {
    const reader = (value as ReadableStream<Uint8Array>).getReader();
    let buffered = new Uint8Array(0);
    for (;;) {
      const { done, value: chunk } = await reader.read();
      if (done) break;
      if (!chunk || chunk.byteLength === 0) continue;
      const merged = new Uint8Array(buffered.byteLength + chunk.byteLength);
      merged.set(buffered, 0);
      merged.set(chunk, buffered.byteLength);
      buffered = merged;
      while (buffered.byteLength >= TELEGRAM_BLOB_PART_BYTES) {
        yield buffered.slice(0, TELEGRAM_BLOB_PART_BYTES);
        buffered = buffered.slice(TELEGRAM_BLOB_PART_BYTES);
      }
    }
    if (buffered.byteLength > 0) yield buffered;
    return;
  }

  const bytes = await toBytes(value);
  for (let offset = 0; offset < bytes.byteLength; offset += TELEGRAM_BLOB_PART_BYTES) {
    yield bytes.slice(offset, offset + TELEGRAM_BLOB_PART_BYTES);
  }
}

export const createTelegramBlobStore = (config: TelegramBlobStoreConfig): BlobStoreAdapter => {
  const fetchImpl = config.fetchImpl ?? fetch;
  const apiBase = `https://api.telegram.org/bot${config.botToken}`;
  const fileBase = `https://api.telegram.org/file/bot${config.botToken}`;

  const callApi = async <T>(method: string, payload: Record<string, unknown> | FormData): Promise<T> => {
    for (let attempt = 0; ; attempt += 1) {
      const response = await fetchImpl(`${apiBase}/${method}`, {
        method: "POST",
        ...(payload instanceof FormData
          ? { body: payload }
          : {
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify(payload),
            }),
      });
      const body = await response.json().catch(() => null) as {
        ok?: boolean;
        result?: T;
        error_code?: number;
        description?: string;
        parameters?: { retry_after?: number };
      } | null;
      if (response.ok && body?.ok) return body.result as T;

      const retryAfter = body?.parameters?.retry_after;
      if (body?.error_code === 429 && attempt < MAX_RATE_LIMIT_RETRIES) {
        await sleep(Math.min(Math.max(retryAfter ?? 1, 0), 30) * 1000);
        continue;
      }
      throw new Error(`Telegram ${method} failed: ${body?.description ?? `HTTP ${response.status}`}`);
    }
  };

  const sendPart = async (
    objectKey: string,
    partNumber: number,
    bytes: Uint8Array,
  ): Promise<UploadedPartInfo> => {
    if (bytes.byteLength === 0) throw new Error("Telegram blob parts must not be empty");
    if (bytes.byteLength > TELEGRAM_MAX_PART_BYTES) {
      throw new Error(`Telegram blob part exceeds the ${TELEGRAM_MAX_PART_BYTES}-byte download-safe limit`);
    }
    const form = new FormData();
    form.set("chat_id", config.chatId);
    form.set(
      "document",
      new Blob([bytes as BlobPart], { type: "application/octet-stream" }),
      `part-${partNumber}.bin`,
    );
    form.set("caption", `${objectKey} #${partNumber}`.slice(0, 1000));
    form.set("disable_content_type_detection", "true");

    const message = await callApi<{
      message_id: number;
      document?: { file_id: string; file_unique_id: string; file_size?: number };
    }>("sendDocument", form);
    if (!message.document) throw new Error("Telegram sendDocument did not return a document");

    return {
      partNumber,
      chatId: config.chatId,
      messageId: message.message_id,
      fileId: message.document.file_id,
      fileUniqueId: message.document.file_unique_id,
      byteSize: bytes.byteLength,
      sha256: await sha256Hex(bytes),
    };
  };

  const deleteMessages = async (messageIds: number[]): Promise<void> => {
    for (let offset = 0; offset < messageIds.length; offset += 100) {
      const batch = messageIds.slice(offset, offset + 100);
      try {
        await callApi("deleteMessages", { chat_id: config.chatId, message_ids: batch });
      } catch {
        // Best effort: a message that is already gone must not block the
        // manifest update. Fall back to single deletes and ignore misses.
        for (const messageId of batch) {
          await callApi("deleteMessage", { chat_id: config.chatId, message_id: messageId })
            .catch(() => undefined);
        }
      }
    }
  };

  const listPartRows = async (objectKey: string): Promise<TelegramPartRow[]> => {
    const result = await config.db.prepare(
      `SELECT part_number, chat_id, message_id, file_id, file_unique_id, byte_size, sha256,
              file_path, file_path_expires_at
       FROM telegram_blob_parts WHERE object_key = ? ORDER BY part_number ASC`,
    ).bind(objectKey).all<TelegramPartRow>();
    return result.results;
  };

  const replaceObject = async (
    objectKey: string,
    parts: UploadedPartInfo[],
    metadata: BlobHttpMetadata,
  ): Promise<void> => {
    const previous = await listPartRows(objectKey);
    const now = new Date().toISOString();
    const byteSize = parts.reduce((total, part) => total + part.byteSize, 0);

    await config.db.batch([
      config.db.prepare("DELETE FROM telegram_blob_parts WHERE object_key = ?").bind(objectKey),
      config.db.prepare(
        `INSERT INTO telegram_blob_objects (object_key, byte_size, content_type, cache_control, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(object_key) DO UPDATE SET
           byte_size = excluded.byte_size,
           content_type = excluded.content_type,
           cache_control = excluded.cache_control,
           updated_at = excluded.updated_at`,
      ).bind(
        objectKey,
        byteSize,
        metadata.contentType ?? null,
        metadata.cacheControl ?? null,
        now,
        now,
      ),
      ...parts.map((part) => config.db.prepare(
        `INSERT INTO telegram_blob_parts
           (object_key, part_number, chat_id, message_id, file_id, file_unique_id, byte_size, sha256, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).bind(
        objectKey,
        part.partNumber,
        part.chatId,
        part.messageId,
        part.fileId,
        part.fileUniqueId,
        part.byteSize,
        part.sha256,
        now,
      )),
    ]);

    if (previous.length > 0) {
      await deleteMessages(previous.map((part) => part.message_id));
    }
  };

  const resolveFilePath = async (objectKey: string, part: TelegramPartRow): Promise<string> => {
    if (part.file_path && part.file_path_expires_at && part.file_path_expires_at > Date.now()) {
      return part.file_path;
    }
    const file = await callApi<{ file_path?: string }>("getFile", { file_id: part.file_id });
    if (!file.file_path) throw new Error("Telegram getFile did not return a file path");
    await config.db.prepare(
      `UPDATE telegram_blob_parts SET file_path = ?, file_path_expires_at = ?
       WHERE object_key = ? AND part_number = ?`,
    ).bind(file.file_path, Date.now() + FILE_PATH_CACHE_MS, objectKey, part.part_number).run()
      .catch(() => undefined);
    return file.file_path;
  };

  const downloadPart = async (objectKey: string, part: TelegramPartRow): Promise<Uint8Array> => {
    let filePath = await resolveFilePath(objectKey, part);
    let response = await fetchImpl(`${fileBase}/${filePath}`);
    if (response.status === 404 || response.status === 410) {
      // Cached paths are guaranteed for at least an hour, but refresh once
      // in case Telegram rotated the path earlier.
      part.file_path = null;
      part.file_path_expires_at = null;
      filePath = await resolveFilePath(objectKey, part);
      response = await fetchImpl(`${fileBase}/${filePath}`);
    }
    if (!response.ok) throw new Error(`Telegram file download failed: HTTP ${response.status}`);
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (bytes.byteLength !== part.byte_size) {
      throw new Error(
        `Telegram part ${part.part_number} size mismatch: expected ${part.byte_size}, got ${bytes.byteLength}`,
      );
    }
    return bytes;
  };

  const multipartUpload = (objectKey: string, uploadId: string): BlobMultipartUploadAdapter => ({
    uploadId,
    async uploadPart(partNumber, value) {
      const bytes = await toBytes(value);
      const uploaded = await sendPart(objectKey, partNumber, bytes);

      const existing = await config.db.prepare(
        `SELECT message_id FROM telegram_blob_upload_parts WHERE upload_id = ? AND part_number = ?`,
      ).bind(uploadId, partNumber).first<{ message_id: number }>();
      await config.db.prepare(
        `INSERT INTO telegram_blob_upload_parts
           (upload_id, part_number, chat_id, message_id, file_id, file_unique_id, byte_size, sha256, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(upload_id, part_number) DO UPDATE SET
           chat_id = excluded.chat_id,
           message_id = excluded.message_id,
           file_id = excluded.file_id,
           file_unique_id = excluded.file_unique_id,
           byte_size = excluded.byte_size,
           sha256 = excluded.sha256,
           created_at = excluded.created_at`,
      ).bind(
        uploadId,
        partNumber,
        uploaded.chatId,
        uploaded.messageId,
        uploaded.fileId,
        uploaded.fileUniqueId,
        uploaded.byteSize,
        uploaded.sha256,
        new Date().toISOString(),
      ).run();
      if (existing && existing.message_id !== uploaded.messageId) {
        await deleteMessages([existing.message_id]);
      }
      return { partNumber, etag: uploaded.fileUniqueId };
    },
    async complete(parts: BlobUploadedPart[]) {
      const upload = await config.db.prepare(
        `SELECT content_type, cache_control FROM telegram_blob_uploads WHERE upload_id = ?`,
      ).bind(uploadId).first<{ content_type: string | null; cache_control: string | null }>();
      if (!upload) throw new Error(`Telegram multipart upload ${uploadId} was not found`);

      const pending = await config.db.prepare(
        `SELECT part_number, chat_id, message_id, file_id, file_unique_id, byte_size, sha256
         FROM telegram_blob_upload_parts WHERE upload_id = ? ORDER BY part_number ASC`,
      ).bind(uploadId).all<TelegramPartRow>();
      const pendingByNumber = new Map(pending.results.map((part) => [part.part_number, part]));

      const ordered = [...parts].sort((left, right) => left.partNumber - right.partNumber);
      const uploadedParts: UploadedPartInfo[] = ordered.map((part) => {
        const row = pendingByNumber.get(part.partNumber);
        if (!row || row.file_unique_id !== part.etag) {
          throw new Error(`Telegram multipart part ${part.partNumber} does not match its recorded ETag`);
        }
        return {
          partNumber: row.part_number,
          chatId: row.chat_id,
          messageId: row.message_id,
          fileId: row.file_id,
          fileUniqueId: row.file_unique_id,
          byteSize: row.byte_size,
          sha256: row.sha256 ?? "",
        };
      });

      await replaceObject(objectKey, uploadedParts, {
        contentType: upload.content_type ?? undefined,
        cacheControl: upload.cache_control ?? undefined,
      });
      await config.db.batch([
        config.db.prepare("DELETE FROM telegram_blob_upload_parts WHERE upload_id = ?").bind(uploadId),
        config.db.prepare("DELETE FROM telegram_blob_uploads WHERE upload_id = ?").bind(uploadId),
      ]);
    },
    async abort() {
      const pending = await config.db.prepare(
        `SELECT message_id FROM telegram_blob_upload_parts WHERE upload_id = ?`,
      ).bind(uploadId).all<{ message_id: number }>();
      if (pending.results.length > 0) {
        await deleteMessages(pending.results.map((part) => part.message_id));
      }
      await config.db.batch([
        config.db.prepare("DELETE FROM telegram_blob_upload_parts WHERE upload_id = ?").bind(uploadId),
        config.db.prepare("DELETE FROM telegram_blob_uploads WHERE upload_id = ?").bind(uploadId),
      ]);
    },
  });

  return {
    async get(objectKey, options): Promise<BlobObjectAdapter | null> {
      const rows = await config.db.prepare(
        `SELECT o.byte_size AS object_byte_size, o.content_type, o.cache_control,
                p.part_number, p.chat_id, p.message_id, p.file_id, p.file_unique_id,
                p.byte_size, p.sha256, p.file_path, p.file_path_expires_at
         FROM telegram_blob_objects o
         LEFT JOIN telegram_blob_parts p ON p.object_key = o.object_key
         WHERE o.object_key = ?
         ORDER BY p.part_number ASC`,
      ).bind(objectKey).all<TelegramPartRow & {
        object_byte_size: number;
        content_type: string | null;
        cache_control: string | null;
      }>();
      if (rows.results.length === 0) return null;

      const object: TelegramObjectRow = {
        byte_size: rows.results[0].object_byte_size,
        content_type: rows.results[0].content_type,
        cache_control: rows.results[0].cache_control,
      };
      const parts = rows.results.filter((row) => row.part_number !== null);
      const size = object.byte_size;

      const requestedRange = options?.range;
      const rangeOffset = requestedRange?.offset ?? 0;
      const rangeLength = requestedRange
        ? Math.max(0, Math.min(requestedRange.length, size - rangeOffset))
        : size;
      const rangeEnd = rangeOffset + rangeLength;

      type Span = { part: TelegramPartRow; sliceStart: number; sliceEnd: number };
      const spans: Span[] = [];
      let partOffset = 0;
      for (const part of parts) {
        const partEnd = partOffset + part.byte_size;
        if (partEnd > rangeOffset && partOffset < rangeEnd) {
          spans.push({
            part,
            sliceStart: Math.max(0, rangeOffset - partOffset),
            sliceEnd: Math.min(part.byte_size, rangeEnd - partOffset),
          });
        }
        partOffset = partEnd;
      }

      let spanIndex = 0;
      const body = new ReadableStream<Uint8Array>({
        async pull(controller) {
          if (spanIndex >= spans.length) {
            controller.close();
            return;
          }
          const span = spans[spanIndex];
          spanIndex += 1;
          try {
            const bytes = await downloadPart(objectKey, span.part);
            controller.enqueue(bytes.slice(span.sliceStart, span.sliceEnd));
            if (spanIndex >= spans.length) controller.close();
          } catch (error) {
            controller.error(error);
          }
        },
      });

      return {
        body,
        size,
        ...(requestedRange ? { range: { offset: rangeOffset, length: rangeLength } } : {}),
        writeHttpMetadata: (headers) => {
          if (object.content_type) headers.set("Content-Type", object.content_type);
          if (object.cache_control) headers.set("Cache-Control", object.cache_control);
        },
      };
    },

    async put(objectKey, value, options) {
      const uploaded: UploadedPartInfo[] = [];
      try {
        let partNumber = 0;
        for await (const chunk of payloadParts(value)) {
          partNumber += 1;
          uploaded.push(await sendPart(objectKey, partNumber, chunk));
        }
      } catch (error) {
        if (uploaded.length > 0) {
          await deleteMessages(uploaded.map((part) => part.messageId));
        }
        throw error;
      }
      await replaceObject(objectKey, uploaded, parseHttpMetadata(options));
    },

    async createMultipartUpload(objectKey, options) {
      const uploadId = crypto.randomUUID();
      const metadata = parseHttpMetadata(options);
      await config.db.prepare(
        `INSERT INTO telegram_blob_uploads (upload_id, object_key, content_type, cache_control, created_at)
         VALUES (?, ?, ?, ?, ?)`,
      ).bind(
        uploadId,
        objectKey,
        metadata.contentType ?? null,
        metadata.cacheControl ?? null,
        new Date().toISOString(),
      ).run();
      return multipartUpload(objectKey, uploadId);
    },

    resumeMultipartUpload(objectKey, uploadId) {
      return multipartUpload(objectKey, uploadId);
    },

    async delete(objectKeys) {
      const keys = Array.isArray(objectKeys) ? objectKeys : [objectKeys];
      for (const objectKey of keys) {
        const parts = await listPartRows(objectKey);
        if (parts.length > 0) {
          await deleteMessages(parts.map((part) => part.message_id));
        }
        await config.db.batch([
          config.db.prepare("DELETE FROM telegram_blob_parts WHERE object_key = ?").bind(objectKey),
          config.db.prepare("DELETE FROM telegram_blob_objects WHERE object_key = ?").bind(objectKey),
        ]);
      }
    },
  };
};
