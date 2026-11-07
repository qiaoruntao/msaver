# Task: local-sqlite fallback is never auto-drained

**Status:** open
**Filed:** 2026-06-28
**Owner crate:** `msaver` (this crate owns both the spill-write *and* the drain, so
the drain belongs here — not in consumers like `endpoint`/`kuaishou_looper`.)

## Problem

`MongodbSaver::save_collection*` writes a record to the local sqlite fallback
(`./sqlite_temp.sqlite`, overridable via `TempSqlitePath`) whenever a MongoDB
write fails or times out, and sets `dirty = true`
(`src/mongodb_saver.rs` `save_collection`, ~lines 113-131; `write_local_inner`).

Nothing in `msaver` ever drains that fallback on its own. The drain
(`clean_local` → `pop_local` → re-insert into Mongo → delete local row → `VACUUM`,
`src/mongodb_saver.rs:458`) is only invoked by the **standalone `clean` binary**
(`src/clean.rs`). That binary is not run automatically — there is no cron and no
pm2 job for it on the hosts. Consumers (`endpoint`, `kuaishou_looper`) only call
`save_collection` and reasonably assume the fallback is self-healing, but it is
not: it is a write-only spillover until someone runs `clean` by hand.

## Evidence (2026-06-28)

- **g.qiaoruntao.com** `endpoint`'s `sqlite_temp.sqlite`: **270 MB, 265
  `WebcastFeedWeb` rows, ids 1..265 contiguous**, oldest 2026-06-11, newest the
  same day this was filed. Contiguous ids from 1 mean **no row has ever been
  deleted** — `clean_local` has never run against g since the file was created
  (right after the 2026-06-10 o→g migration). ~15 failed saves/day accumulating.
- **o.qiaoruntao.com**: same fallback file reached **~70 GB** during the
  2026-06-10 outage window; only shrank back to ~12 KB after `clean` was run
  manually (~2026-06-15).
- Local dev Mac (`android_endpoint/sqlite_temp.sqlite`): 357 MB / 381 stale rows
  from Jan-Feb, drained manually 2026-06-28.

Pattern: every host that runs a `msaver` consumer slowly (or, during an outage,
quickly) accumulates an un-draining fallback that only a manual `clean` run
clears. This risks unbounded disk growth and silent data-at-risk if the file is
ever deleted before draining.

## Proposed fix

Make the fallback **self-draining inside `msaver`** so no external scheduler is
required:

1. On `MongodbSaver::init`, if the fallback table is non-empty, mark `dirty` and
   spawn a background task that periodically (and/or on observed Mongo recovery)
   calls `clean_local`. `dirty`/`cleaning` flags already exist for this.
2. Trigger a drain attempt after a successful Mongo write following failures
   (Mongo is demonstrably reachable again), throttled by the `cleaning` flag.

## Must handle while implementing

- **Poison rows.** `pop_local` returns `Err` and the `clean_local` loop `break`s
  on any non-`11000` Mongo write error (`src/mongodb_saver.rs:573-577`). A single
  un-insertable row would then stall all draining forever. Auto-drain must skip /
  quarantine poison rows instead of stalling.
- **WAL single-writer concurrency.** When a consumer holds the sqlite open in WAL
  mode, a concurrent drain can hit `database is locked`. Set a `busy_timeout`
  and/or serialize writes; the `init` path enables WAL but does not set a busy
  timeout.
- **Second write path.** `src/mongodb_queued_saver.rs` (`Flusher` `Drop`, ~line
  151) writes to the same `saved` table via a separate `rusqlite::Connection`.
  Keep both paths consistent with whatever drain trigger is added.

## Interim manual drain (until fixed)

Run the `clean` binary on the affected host with the consumer's env, e.g. on g:

```
TempSqlitePath=/home/qiaoruntao/executables/endpoint/sqlite_temp.sqlite \
MongoDbSaverStr='<Saved connection str>' \
/home/qiaoruntao/executables/douyin_webcast_fetcher/clean
```

Note WAL contention with the running consumer; cleanest with the consumer
briefly stopped.
