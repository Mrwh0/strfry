# NIP-50 product search

This fork ports the LMDB search engine from [hoytech/strfry PR 160](https://github.com/hoytech/strfry/pull/160)
at `708cb60336db6512c8cc6990ba0b87c8db27efa2` onto `1d71b84`. Search
is **off by default**. No external index service is needed.

## Configuration

Add a `search` block to the existing public marketplace `relay` block:

```text
search {
    enabled = true
    backend = "lmdb"
    indexedKinds = "30018"
}
```

Use the explicit kind even with a minimal config. Do not index private
messages. Keep exact `#t` filtering and issuer-scoped `#d` rating lookups
separate from full text. Existing write policies and read restrictions
still apply.

If `relay.info.nips` is a nonempty JSON list, include `50` there to opt
in to the announcement. The list controls advertising, not access.
An empty setting uses auto-detection. Both NIP-11 and the landing page
withhold 50 while the index is unavailable and refresh when it is ready.
A client that cached NIP-11 during startup needs to fetch it again.

## Operation

Test with a fresh database or an offline copy first. The fork adds LMDB
tables. Do not point an experimental build at the live database. Restart
after changing search settings. Initial catch-up scans historical events,
committing new postings and their checkpoint together in short transactions.
The writer indexes new events during backfill. The first index build,
restart with an incomplete checkpoint, or a stale index can result in
`CLOSED` for search requests. Ordinary tag queries remain usable.

`strfry search_index_stats` reports index sizes and checkpoint version.
Changing indexed kinds does not retroactively rewrite a completed index.
Rebuilding an existing index is an offline maintenance operation: back up
the database and test `search_reindex --restart` on an isolated copy first.
That command clears and recreates the **search index**.

```json
["REQ","products",{"kinds":[30018],"search":"Birchwood Tray","limit":100}]
```

This is a one-shot query: read through `EOSE`, then send `CLOSE`.
Search is not supported for `COUNT` or negentropy. The tokenizer matches
whole alphanumeric tokens of 2-48 bytes, case-insensitive for ASCII. It
indexes event content (including JSON keys) and `subject` tags, not parsed
marketplace fields. Filter irrelevant hits in the client. Ranking uses
BM25 with bounded postings and candidates; common terms can lose old hits.
This is not guaranteed exhaustive history or prefix search.

## Verification

On Linux, build the fork from this branch, then run:

```sh
make test-search-posting test-subid
python3 -m venv build/search-test
build/search-test/bin/pip install nostr-sdk==0.42.1 websockets==10.4
build/search-test/bin/python test/searchMarketplace.py --count 100000 --baseline /path/to/previous/strfry
```

The baseline is a binary, not a database. If omitted the test uses this
build for import too. The test generates random sellers, imports signed
products into a temporary LMDB database, and serves only on loopback.
It checks disabled search, NIP-11 readiness without a restart, an
interleaved live publication, old title and description hits, a restart,
and explicit and automatic NIP lists. Timing covers 40 sequential queries
per term on a warm connection, including decoding through `EOSE`.

One Linux loopback run (`-O1`, baseline `e96f967`, 500 sellers) indexed
100,000 historical products plus one live listing. Startup to NIP-50
advertisement took 26.62 seconds, excluding generation and import. The
relay reported 222.2 MiB RSS, including mapped pages; `data.mdb` used
200.6 MiB of allocated disk space. These are single-client observations,
not hosted throughput guarantees.

| Query | Results | Median | p95 |
| --- | ---: | ---: | ---: |
| Birchwood Tray | 1 | 1.16 ms | 2.16 ms |
| canvas | 100 | 23.42 ms | 25.99 ms |
| missingword | 0 | 0.17 ms | 0.27 ms |
