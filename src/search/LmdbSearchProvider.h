#pragma once

#include "SearchProvider.h"
#include "Tokenizer.h"
#include "KindMatcher.h"
#include "Decompressor.h"
#include "events.h"
#include "golpe.h"
#include <tao/json.hpp>
#include <algorithm>
#include <cmath>
#include <mutex>
#include <thread>
#include <chrono>
#include <functional>
#include <atomic>
#include <endian.h>


// Pack posting: [levId:48][tf:16] stored as big-endian uint64 so that
// MDB_DUPSORT's default memcmp ordering on the raw bytes equals numeric order
// on the packed value. Without this, host-endian (LE on x86_64) storage causes
// MDB_APPENDDUP to silently fail (and lmdbxx::dbi_put silently swallows
// MDB_KEYEXIST) whenever a new levId's byte sequence is less than the previous
// stored entry — dropping postings across every 256/65536/16M boundary.
inline uint64_t packPosting(uint64_t levId, uint16_t tf) {
    return htobe64((levId << 16) | tf);
}

inline void unpackPosting(uint64_t stored, uint64_t &levId, uint16_t &tf) {
    uint64_t packed = be64toh(stored);
    levId = packed >> 16;
    tf = static_cast<uint16_t>(packed & 0xFFFF);
}

// Pack doc metadata: [docLen:16][kind:16][reserved:32] as host-endian uint64
inline uint64_t packDocMeta(uint16_t docLen, uint16_t kind) {
    return (static_cast<uint64_t>(docLen) << 48) | (static_cast<uint64_t>(kind) << 32);
}

inline void unpackDocMeta(uint64_t packed, uint16_t &docLen, uint16_t &kind) {
    docLen = static_cast<uint16_t>(packed >> 48);
    kind = static_cast<uint16_t>((packed >> 32) & 0xFFFF);
}


// LMDB-backed search provider with BM25 scoring
class LmdbSearchProvider : public ISearchProvider {
private:
    static constexpr float k1 = 1.2f;
    static constexpr float b = 0.75f;

    mutable std::once_flag kindMatcherOnce;
    mutable KindMatcher kindMatcher;
    std::atomic<bool> caughtUp{false};

    const KindMatcher& getKindMatcher() const {
        std::call_once(kindMatcherOnce, [this]() {
            kindMatcher = KindMatcher::parse(cfg().relay__search__indexedKinds);

            if (kindMatcher.hasError()) {
                LE << "Search indexedKinds config error: " << kindMatcher.getError();
                LE << "Search indexing disabled due to invalid configuration";
            } else {
                LI << "Search indexedKinds: " << kindMatcher.toString();
            }
        });
        return kindMatcher;
    }

    bool shouldIndexKind(uint64_t kind) const {
        return getKindMatcher().matches(kind);
    }


    uint64_t getTotalDocs(lmdb::txn &txn) const {
        return env.dbi_SearchDocMeta.stat(txn).ms_entries;
    }

    uint64_t getDocFreq(lmdb::txn &txn, const std::string &token) const {
        auto cursor = lmdb::cursor::open(txn, env.dbi_SearchIndex);

        std::string_view key(token.data(), token.size());
        std::string_view val;

        return cursor.get(key, val, MDB_SET) ? cursor.count() : 0;
    }

    float getAvgDocLen(lmdb::txn &txn) const {
        uint64_t totalLen = 0;
        uint64_t count = 0;

        auto cursor = lmdb::cursor::open(txn, env.dbi_SearchDocMeta);

        std::string_view key, val;
        if (cursor.get(key, val, MDB_FIRST)) {
            do {
                uint64_t packed = lmdb::from_sv<uint64_t>(val);
                uint16_t docLen, kind;
                unpackDocMeta(packed, docLen, kind);
                totalLen += docLen;
                count++;
            } while (cursor.get(key, val, MDB_NEXT));
        }

        return count > 0 ? static_cast<float>(totalLen) / count : 0.0f;
    }

    float computeIDF(uint64_t N, uint64_t df) const {
        if (df == 0) return 0.0f;
        return std::log((N - df + 0.5f) / (df + 0.5f) + 1.0f);
    }

    float computeBM25(uint64_t docLen, float avgDocLen, const std::vector<std::pair<std::string, uint16_t>> &termFreqs,
                      const std::vector<float> &idfs) const {
        float score = 0.0f;

        for (size_t i = 0; i < termFreqs.size(); i++) {
            uint16_t tf = termFreqs[i].second;
            float idf = idfs[i];

            float numerator = tf * (k1 + 1.0f);
            float denominator = tf + k1 * (1.0f - b + b * docLen / avgDocLen);

            score += idf * (numerator / denominator);
        }

        return score;
    }

    void persistSearchState(lmdb::txn &txn, uint64_t lastIndexedLevId, uint64_t indexVersion) const {
        auto stateView = env.lookup_SearchState(txn, 1);
        if (!stateView) {
            env.insert_SearchState(txn, lastIndexedLevId, indexVersion);
            return;
        }

        defaultDb::environment::Updates_SearchState upd;
        upd.lastIndexedLevId = lastIndexedLevId;
        if (stateView->indexVersion() != indexVersion) {
            upd.indexVersion = indexVersion;
        }
        env.update_SearchState(txn, *stateView, upd);
    }

    // One-shot stale-index detection. Triggered lazily on first use so we
    // don't need a separate init step. When the on-disk SearchState carries
    // an indexVersion other than kIndexVersion (and the index has any data),
    // the binary's pack/unpack format is incompatible with what's stored —
    // mixing the two would corrupt the dup tree and trigger silent
    // MDB_APPENDDUP failures. We refuse to index, refuse to serve search,
    // and log loud instructions to run `search_reindex --restart`.
    mutable std::once_flag staleCheckOnce;
    mutable std::atomic<bool> staleIndex{false};

    void checkStale() const {
        std::call_once(staleCheckOnce, [this]() {
            try {
                auto txn = env.txn_ro();
                auto stateView = env.lookup_SearchState(txn, 1);
                if (!stateView) return; // no index — fresh start at kIndexVersion

                uint64_t storedVer = stateView->indexVersion();
                if (storedVer == kIndexVersion) return; // current
                if (storedVer == 0) {
                    // In-progress rebuild from an earlier code version.
                    // If no actual SearchIndex data has been written yet,
                    // it's safe to proceed (operator will rebuild forward).
                    auto cursor = lmdb::cursor::open(txn, env.dbi_SearchIndex);
                    std::string_view k, v;
                    if (!cursor.get(k, v, MDB_FIRST)) return; // truly empty
                }

                staleIndex.store(true, std::memory_order_relaxed);
                LE << "Search index is stale (stored version " << storedVer
                   << ", expected " << kIndexVersion
                   << "). Run `strfry search_reindex --restart` to rebuild. "
                   << "Indexing is paused and search queries return no results until rebuild.";
            } catch (std::exception &e) {
                LW << "checkStale failed: " << e.what();
            }
        });
    }

public:
    // Indexing format/layout version. Bumped to 2 when posting bytes switched
    // from host-endian to big-endian — see packPosting/unpackPosting. Any
    // increment forces operators to run `search_reindex --restart`.
    static constexpr uint64_t kIndexVersion = 2;

    bool isStale() const {
        checkStale();
        return staleIndex.load(std::memory_order_relaxed);
    }

    LmdbSearchProvider() {
        auto txn = env.txn_ro();
        auto head = env.get_largest_integer_key_or_zero(txn, env.dbi_EventPayload);
        auto state = env.lookup_SearchState(txn, 1);
        caughtUp = head == 0 || (state && state->lastIndexedLevId() >= head);
    }

    bool healthy() const override {
        // New writes are indexed synchronously; only historical catch-up gates readiness.
        return cfg().relay__search__enabled && cfg().relay__search__backend == "lmdb" &&
               caughtUp && !isStale() && !getKindMatcher().hasError();
    }

    bool indexEventWithTxnHook(uint64_t levId, std::string_view json, uint64_t kind, uint64_t created_at,
                               const std::function<void(lmdb::txn &)> &txnHook = {}) {
        if (isStale()) return false;
        if (!shouldIndexKind(kind)) return false;

        auto txn = lmdb::txn::begin(env.lmdb_env);
        bool indexed = indexDocument(txn, levId, kind, tao::json::from_string(json));
        if (indexed && txnHook) txnHook(txn);
        txn.commit();
        return indexed;
    }

private:
    bool indexDocument(lmdb::txn &txn, uint64_t levId, uint64_t kind, const tao::json::value &eventJson) {
        std::string_view existingMeta;
        if (env.dbi_SearchDocMeta.get(txn, lmdb::to_sv<uint64_t>(levId), existingMeta)) return true;
        std::string text = Tokenizer::extractText(eventJson);
        if (text.empty()) return false;

        auto tokens = Tokenizer::tokenize(text);
        if (tokens.empty()) return false;

        uint32_t docLen = 0;
        for (const auto &token : tokens) {
            docLen += token.tf;
        }
        if (docLen > 65535) docLen = 65535; // Clamp to uint16 max

        uint64_t docMetaPacked = packDocMeta(docLen, static_cast<uint16_t>(kind));
        if (!env.dbi_SearchDocMeta.put(txn, lmdb::to_sv<uint64_t>(levId),
                                       lmdb::to_sv<uint64_t>(docMetaPacked))) {
            LE << "SearchDocMeta put returned false for levId=" << levId
               << " (likely MDB_KEYEXIST despite presence check — indicates a bug)";
        }

        uint64_t maxPostings = cfg().relay__search__maxPostingsPerToken;
        auto cursor = lmdb::cursor::open(txn, env.dbi_SearchIndex);

        for (const auto &token : tokens) {
            uint64_t posting = packPosting(levId, token.tf);

            // Backfill can interleave with newer writes, so duplicate keys are not append-only.
            env.dbi_SearchIndex.put(txn, token.text, lmdb::to_sv<uint64_t>(posting));

            uint64_t count = 0;
            std::string_view key = token.text;
            std::string_view val;

            if (cursor.get(key, val, MDB_SET)) {
                count = cursor.count();
            }

            // If over limit, delete (count - maxPostings) oldest entries
            if (count > maxPostings) {
                uint64_t toDelete = count - maxPostings;

                // Re-position cursor to first duplicate and delete oldest
                key = token.text; // Reset key for MDB_SET
                if (cursor.get(key, val, MDB_SET)) {
                    for (uint64_t i = 0; i < toDelete; i++) {
                        cursor.del(); // Oldest by big-endian levId
                        if (i + 1 < toDelete && !cursor.get(key, val, MDB_NEXT_DUP)) break;
                    }
                }
            }
        }

        return true;
    }

public:
    void indexEvent(uint64_t levId, std::string_view json, uint64_t kind, uint64_t created_at) override {
        indexEventWithTxnHook(levId, json, kind, created_at, nullptr);
    }

    void deleteEvent(uint64_t levId) override {
        if (isStale()) return;
        try {
            auto txn = lmdb::txn::begin(env.lmdb_env);

            try {
                env.dbi_SearchDocMeta.del(txn, lmdb::to_sv<uint64_t>(levId));
            } catch (...) {
                // Entry may not exist, that's ok
            }
            {
                auto cursor = lmdb::cursor::open(txn, env.dbi_SearchIndex);

                std::string_view key, val;
                if (cursor.get(key, val, MDB_FIRST)) {
                    do {
                        // Check all duplicates for this key
                        std::string_view dupKey = key;
                        std::string_view dupVal;

                        if (cursor.get(dupKey, dupVal, MDB_FIRST_DUP)) {
                            do {
                                uint64_t posting = lmdb::from_sv<uint64_t>(dupVal);
                                uint64_t postingLevId;
                                uint16_t tf;
                                unpackPosting(posting, postingLevId, tf);

                                if (postingLevId == levId) {
                                    cursor.del();
                                }
                            } while (cursor.get(dupKey, dupVal, MDB_NEXT_DUP));
                        }
                    } while (cursor.get(key, val, MDB_NEXT_NODUP));
                }
            }

            txn.commit();

        } catch (std::exception &e) {
            LE << "Failed to delete event from search index levId=" << levId << ": " << e.what();
        }
    }

    std::vector<SearchHit> query(const SearchQuery& q, lmdb::txn &txn) override {
        std::vector<SearchHit> results;

        if (isStale()) return results;

        try {
            // Parse query into tokens
            auto queryTokens = Tokenizer::parseQuery(q.q);
            if (queryTokens.empty()) return results;

            // Enforce max query terms limit
            if (queryTokens.size() > cfg().relay__search__maxQueryTerms) {
                queryTokens.resize(cfg().relay__search__maxQueryTerms);
            }

            // Compute df for each query term first — a missing token short-circuits
            // the query without paying for the O(N) corpus-stat cursor walks below.
            std::vector<uint64_t> dfs;
            dfs.reserve(queryTokens.size());
            for (const auto &token : queryTokens) {
                uint64_t df = getDocFreq(txn, token);
                if (df == 0) return results;
                dfs.push_back(df);
            }

            // Get corpus statistics
            uint64_t N = getTotalDocs(txn);
            if (N == 0) return results;

            float avgDocLen = getAvgDocLen(txn);

            // Compute IDF for each query term using already-collected dfs
            std::vector<float> idfs;
            idfs.reserve(dfs.size());
            for (uint64_t df : dfs) {
                idfs.push_back(computeIDF(N, df));
            }

            // Collect candidate documents
            // Strategy: Fetch postings for each query term, union all docs, compute scores
            flat_hash_map<uint64_t, std::vector<std::pair<std::string, uint16_t>>> docTerms; // levId -> [(token, tf)]

            for (size_t i = 0; i < queryTokens.size(); i++) {
                const auto &token = queryTokens[i];

                auto cursor = lmdb::cursor::open(txn, env.dbi_SearchIndex);
                std::string_view key(token.data(), token.size());
                std::string_view val;

                // Use MDB_SET to find the key, then MDB_FIRST_DUP to ensure we start from the first duplicate
                if (cursor.get(key, val, MDB_SET)) {
                    // Position to first duplicate for this key
                    if (cursor.get(key, val, MDB_FIRST_DUP)) {
                        uint64_t fetchedPostings = 0;
                        uint64_t maxFetch = cfg().relay__search__maxPostingsPerToken;

                        do {
                            if (fetchedPostings >= maxFetch) break;

                            uint64_t posting = lmdb::from_sv<uint64_t>(val);
                            uint64_t levId;
                            uint16_t tf;
                            unpackPosting(posting, levId, tf);

                            docTerms[levId].push_back({token, tf});
                            fetchedPostings++;
                        } while (cursor.get(key, val, MDB_NEXT_DUP));
                    }
                }
            }

            // Limit candidate documents
            if (docTerms.size() > cfg().relay__search__maxCandidateDocs) {
                // Two modes: order-based or weighted ranking
                std::string mode = cfg().relay__search__candidateRankMode;
                if (mode == "weighted") {
                    // Weighted ranking: score = w_terms * norm(terms) + w_tf * norm(tfSum) + w_recency * norm(recency)
                    // Normalization:
                    //  - terms: matchedTerms / queryTokens.size()
                    //  - tfSum: tfSum / maxTfSum over candidates
                    //  - recency: levId / head
                    uint64_t head = env.get_largest_integer_key_or_zero(txn, env.dbi_EventPayload);
                    uint32_t maxTfSum = 0;
                    for (const auto &kv : docTerms) {
                        uint32_t s = 0; for (const auto &p : kv.second) s += p.second; if (s > maxTfSum) maxTfSum = s;
                    }
                    float denomTerms = queryTokens.size() > 0 ? static_cast<float>(queryTokens.size()) : 1.0f;
                    float denomTf = maxTfSum > 0 ? static_cast<float>(maxTfSum) : 1.0f;
                    float denomRec = head > 0 ? static_cast<float>(head) : 1.0f;

                    uint64_t wTerms = cfg().relay__search__rankWeightTerms;
                    uint64_t wTf = cfg().relay__search__rankWeightTf;
                    uint64_t wRec = cfg().relay__search__rankWeightRecency;

                    struct Scored { uint64_t levId; float score; };
                    std::vector<Scored> scored;
                    scored.reserve(docTerms.size());
                    for (const auto &[levId, terms] : docTerms) {
                        uint32_t tfSum = 0; for (const auto &p : terms) tfSum += p.second;
                        float tNorm = static_cast<float>(terms.size()) / denomTerms;
                        float tfNorm = static_cast<float>(tfSum) / denomTf;
                        float rNorm = static_cast<float>(levId) / denomRec;
                        float s = wTerms * tNorm + wTf * tfNorm + wRec * rNorm;
                        scored.push_back(Scored{ levId, s });
                    }
                    std::sort(scored.begin(), scored.end(), [](const Scored &a, const Scored &b){ return a.score > b.score; });

                    flat_hash_map<uint64_t, std::vector<std::pair<std::string, uint16_t>>> limited;
                    uint64_t maxKeep = cfg().relay__search__maxCandidateDocs;
                    size_t kept = 0;
                    for (const auto &s : scored) {
                        if (kept++ >= maxKeep) break;
                        auto it = docTerms.find(s.levId);
                        if (it != docTerms.end()) limited.emplace(s.levId, std::move(it->second));
                    }
                    docTerms = std::move(limited);
                } else {
                    // Order-based ranking by configured key order
                    struct CandInfo { uint64_t levId; uint32_t matchedTerms; uint32_t tfSum; };
                    std::vector<CandInfo> ranked; ranked.reserve(docTerms.size());
                    for (const auto &[levId, terms] : docTerms) {
                        uint32_t tfSum = 0; for (const auto &kv : terms) tfSum += kv.second;
                        ranked.push_back(CandInfo{ levId, static_cast<uint32_t>(terms.size()), tfSum });
                    }

                    auto strategy = cfg().relay__search__candidateRanking;
                    auto cmp_terms_tf_recency = [](const CandInfo &a, const CandInfo &b){
                        if (a.matchedTerms != b.matchedTerms) return a.matchedTerms > b.matchedTerms;
                        if (a.tfSum != b.tfSum) return a.tfSum > b.tfSum;
                        return a.levId > b.levId;
                    };
                    auto cmp_terms_recency_tf = [](const CandInfo &a, const CandInfo &b){
                        if (a.matchedTerms != b.matchedTerms) return a.matchedTerms > b.matchedTerms;
                        if (a.levId != b.levId) return a.levId > b.levId;
                        return a.tfSum > b.tfSum;
                    };
                    auto cmp_tf_terms_recency = [](const CandInfo &a, const CandInfo &b){
                        if (a.tfSum != b.tfSum) return a.tfSum > b.tfSum;
                        if (a.matchedTerms != b.matchedTerms) return a.matchedTerms > b.matchedTerms;
                        return a.levId > b.levId;
                    };
                    auto cmp_tf_recency_terms = [](const CandInfo &a, const CandInfo &b){
                        if (a.tfSum != b.tfSum) return a.tfSum > b.tfSum;
                        if (a.levId != b.levId) return a.levId > b.levId;
                        return a.matchedTerms > b.matchedTerms;
                    };
                    auto cmp_recency_terms_tf = [](const CandInfo &a, const CandInfo &b){
                        if (a.levId != b.levId) return a.levId > b.levId;
                        if (a.matchedTerms != b.matchedTerms) return a.matchedTerms > b.matchedTerms;
                        return a.tfSum > b.tfSum;
                    };
                    auto cmp_recency_tf_terms = [](const CandInfo &a, const CandInfo &b){
                        if (a.levId != b.levId) return a.levId > b.levId;
                        if (a.tfSum != b.tfSum) return a.tfSum > b.tfSum;
                        return a.matchedTerms > b.matchedTerms;
                    };

                    if (strategy == "terms-recency-tf") std::sort(ranked.begin(), ranked.end(), cmp_terms_recency_tf);
                    else if (strategy == "tf-terms-recency") std::sort(ranked.begin(), ranked.end(), cmp_tf_terms_recency);
                    else if (strategy == "tf-recency-terms") std::sort(ranked.begin(), ranked.end(), cmp_tf_recency_terms);
                    else if (strategy == "recency-terms-tf") std::sort(ranked.begin(), ranked.end(), cmp_recency_terms_tf);
                    else if (strategy == "recency-tf-terms") std::sort(ranked.begin(), ranked.end(), cmp_recency_tf_terms);
                    else std::sort(ranked.begin(), ranked.end(), cmp_terms_tf_recency);

                    flat_hash_map<uint64_t, std::vector<std::pair<std::string, uint16_t>>> limited;
                    uint64_t maxKeep = cfg().relay__search__maxCandidateDocs;
                    size_t kept = 0;
                    for (const auto &ci : ranked) {
                        if (kept++ >= maxKeep) break;
                        auto it = docTerms.find(ci.levId);
                        if (it != docTerms.end()) limited.emplace(ci.levId, std::move(it->second));
                    }
                    docTerms = std::move(limited);
                }
            }

            // Fetch doc metadata and compute BM25 scores
            for (const auto &[levId, termFreqs] : docTerms) {
                std::string_view val;

                if (!env.dbi_SearchDocMeta.get(txn, lmdb::to_sv<uint64_t>(levId), val)) continue; // Doc deleted

                uint64_t packed = lmdb::from_sv<uint64_t>(val);
                uint16_t docLen, kind;
                unpackDocMeta(packed, docLen, kind);

                // Apply kind filter if specified
                if (q.kinds.has_value()) {
                    bool kindMatches = false;
                    for (uint64_t k : *q.kinds) {
                        if (k == kind) {
                            kindMatches = true;
                            break;
                        }
                    }
                    if (!kindMatches) continue;
                }

                // Compute BM25 score with optional recency tie-breaker
                // levId is monotonically increasing (newer events have higher levId)
                // If recencyBoostPercent (> 0), add a small recency boost normalized by percent/100
                float bm25Score = computeBM25(docLen, avgDocLen, termFreqs, idfs);
                float score = bm25Score;

                uint64_t recencyBoostPercent = cfg().relay__search__recencyBoostPercent;
                // Clamp to [0, 100] to avoid unexpected scaling
                if (recencyBoostPercent > 100) recencyBoostPercent = 100;
                if (recencyBoostPercent > 0 && N > 0) {
                    float factor = static_cast<float>(recencyBoostPercent) / 100.0f; // 1 = 1%
                    float recencyBoost = (static_cast<float>(levId) / static_cast<float>(N)) * factor;
                    score += recencyBoost;
                }

                results.push_back({levId, score});
            }

            // Sort by score descending (BM25 + optional recency tie-breaker if configured)
            std::sort(results.begin(), results.end(), [](const SearchHit &a, const SearchHit &b) {
                return a.score > b.score;
            });

            // Over-fetch to compensate for SearchRunner's post-filtering
            // SearchRunner will apply full filter matching (tags, etc.) which may drop results
            // Fetch (limit × overfetchFactor) candidates, bounded by maxCandidateDocs
            uint64_t overfetchFactor = cfg().relay__search__overfetchFactor;
            uint64_t overFetchLimit = std::min(q.limit * overfetchFactor, uint64_t(cfg().relay__search__maxCandidateDocs));
            if (results.size() > overFetchLimit) {
                results.resize(overFetchLimit);
            }

        } catch (std::exception &e) {
            LE << "Search query failed: " << e.what();
            return {};
        }

        return results;
    }

    // Background catch-up indexer - indexes events that were written before search was enabled
    // or while indexing was offline. Should be run in a background thread.
    void runCatchupIndexer(std::atomic<bool> &running) {
        try {
            if (isStale()) {
                LE << "Search catch-up indexer not starting: index is stale, run `search_reindex --restart`";
                return;
            }
            LI << "Search catch-up indexer started";

            Decompressor decomp; // For decompressing event payloads

            while (running) {
                auto txn = lmdb::txn::begin(env.lmdb_env, nullptr, MDB_RDONLY);

                // Get last indexed levId from SearchState
                uint64_t lastIndexedLevId = 0;
                auto stateView = env.lookup_SearchState(txn, 1); // ID 1 is the single state record
                if (stateView) {
                    lastIndexedLevId = stateView->lastIndexedLevId();
                }

                // Get current head (most recent levId)
                uint64_t mostRecentLevId = env.get_largest_integer_key_or_zero(txn, env.dbi_EventPayload);

                if (lastIndexedLevId >= mostRecentLevId) {
                    // Index is caught up
                    txn.commit();
                    caughtUp = true;
                    std::this_thread::sleep_for(std::chrono::seconds(10));
                    continue;
                }

                uint64_t startLevId = lastIndexedLevId + 1;
                uint64_t endLevId = std::min(lastIndexedLevId + 1000, mostRecentLevId); // Batch size: 1000 events

                LI << "Search indexer catching up: " << startLevId << " to " << endLevId << " (head: " << mostRecentLevId << ")";

                txn.commit();

                // Index batch
                uint64_t indexed = 0;
                uint64_t skipped = 0;
                uint64_t lastProcessedLevId = lastIndexedLevId;

                // Commit postings and progress together. Bound the write lock so live
                // publications can interleave without syncing once per historical event.
                while (lastProcessedLevId < endLevId && running) {
                    auto wtxn = lmdb::txn::begin(env.lmdb_env);
                    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(5);
                    uint64_t batchEnd = std::min(lastProcessedLevId + 64, endLevId);
                    do {
                        uint64_t levId = ++lastProcessedLevId;
                        std::string_view payload;
                        if (!env.dbi_EventPayload.get(wtxn, lmdb::to_sv<uint64_t>(levId), payload)) {
                            skipped++;
                            continue;
                        }
                        auto json = tao::json::from_string(decodeEventPayload(wtxn, decomp, payload, nullptr, nullptr));
                        auto kind = json.at("kind").get_unsigned();
                        if (shouldIndexKind(kind) && indexDocument(wtxn, levId, kind, json)) indexed++;
                        else skipped++;
                    } while (lastProcessedLevId < batchEnd && running && std::chrono::steady_clock::now() < deadline);
                    persistSearchState(wtxn, lastProcessedLevId, kIndexVersion);
                    wtxn.commit();
                }

                if (lastProcessedLevId == mostRecentLevId) caughtUp = true;
                // Always log progress so it doesn't appear stuck
                LI << "Search indexer: indexed=" << indexed << " skipped=" << skipped
                   << " range=[" << startLevId << ".." << lastProcessedLevId << "]"
                   << " head=" << mostRecentLevId;

                // Small sleep to avoid busy loop
                if (endLevId >= mostRecentLevId) {
                    std::this_thread::sleep_for(std::chrono::seconds(10));
                } else {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
            }

            LI << "Search catch-up indexer stopped";

        } catch (std::exception &e) {
            caughtUp = false;
            LE << "Search catch-up indexer failed: " << e.what();
        }
    }
};
