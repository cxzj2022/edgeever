import type {
  BlobObjectAdapter,
  BlobStoreAdapter,
  DatabaseAdapter,
  StorageAdapter,
} from "./storage-contract";
import { createTelegramBlobStore } from "./telegram-blob-store";

// Compile-time guard: native Cloudflare R2ObjectBody must stay structurally compatible
// with BlobObjectAdapter (for example, adding a `blob?: Blob` field collides with
// R2ObjectBody.blob(): Promise<Blob> and breaks every R2 blob download at runtime).
type AssertAssignable<To, _From extends To> = true;
type _AssertCloudflareR2ObjectCompatible = AssertAssignable<
  Omit<BlobObjectAdapter, "range">,
  R2ObjectBody
>;

/** Native Worker bindings are mentioned only at this platform boundary. */
export type CloudflareStorageBindings = {
  DB: DatabaseAdapter;
  RESOURCES?: BlobStoreAdapter;
  TG_BOT_TOKEN?: string;
  TG_CHAT_ID?: string;
};

/**
 * Adapts native Cloudflare bindings to the storage surface consumed by the
 * application. No route or service should construct this shape directly.
 *
 * When TG_BOT_TOKEN and TG_CHAT_ID secrets are present, attachment bytes
 * are stored in a private Telegram channel and no R2 binding is needed.
 * Otherwise the native R2 RESOURCES binding is used exactly as before.
 */
export const createCloudflareStorageAdapter = (
  bindings: CloudflareStorageBindings,
): StorageAdapter => {
  const botToken = bindings.TG_BOT_TOKEN?.trim();
  const chatId = bindings.TG_CHAT_ID?.trim();
  const telegramStore = botToken && chatId
    ? createTelegramBlobStore({ botToken, chatId, db: bindings.DB })
    : undefined;

  return {
    db: bindings.DB,
    resources: telegramStore ?? (bindings.RESOURCES as BlobStoreAdapter),
    diagnostics: {
      database: "d1",
      resources: telegramStore ? "telegram" : "r2",
      migrationTable: "d1_migrations",
    },
  };
};
