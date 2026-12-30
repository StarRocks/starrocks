// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.
// (https://developers.google.com/open-source/licenses/bsd)

#include "base/container/lru_cache.h"

#include <rapidjson/document.h>

#include <cstdlib>

#include "base/logging.h"

namespace starrocks {

uint32_t CacheKey::hash(const char* data, size_t n, uint32_t seed) const {
    // Similar to murmur hash
    const uint32_t m = 0xc6a4a793;
    const uint32_t r = 24;
    const char* limit = data + n;
    uint32_t h = seed ^ (n * m);

    // Pick up four bytes at a time
    while (data + 4 <= limit) {
        uint32_t w = _decode_fixed32(data);
        data += 4;
        h += w;
        h *= m;
        h ^= (h >> 16);
    }

    // Pick up remaining bytes
    switch (limit - data) {
    case 3:
        h += static_cast<unsigned char>(data[2]) << 16;

        // fall through
    case 2:
        h += static_cast<unsigned char>(data[1]) << 8;

        // fall through
    case 1:
        h += static_cast<unsigned char>(data[0]);
        h *= m;
        h ^= (h >> r);
        break;

    default:
        break;
    }

    return h;
}

Cache::~Cache() = default;

bool Cache::replace_if(const CacheKey&, void*, size_t, void (*)(const CacheKey&, void*), bool (*)(void*, const void*),
                       const void*, CachePriority) {
    return false;
}

// LRU cache implementation
LRUHandle* HandleTable::lookup(const CacheKey& key, uint32_t hash) {
    return *_find_pointer(key, hash);
}

LRUHandle* HandleTable::insert(LRUHandle* h) {
    LRUHandle** ptr = _find_pointer(h->key(), h->hash);
    LRUHandle* old = *ptr;
    h->next_hash = (old == nullptr ? nullptr : old->next_hash);
    *ptr = h;

    if (old == nullptr) {
        ++_elems;

        if (_elems > _length) {
            // Since each cache entry is fairly large, we aim for a small
            // average linked list length (<= 1).
            if (!_resize()) {
                return nullptr;
            }
        }
    }

    return old;
}

LRUHandle* HandleTable::remove(const CacheKey& key, uint32_t hash) {
    LRUHandle** ptr = _find_pointer(key, hash);
    LRUHandle* result = *ptr;

    if (result != nullptr) {
        *ptr = result->next_hash;
        --_elems;
    }

    return result;
}

LRUHandle** HandleTable::_find_pointer(const CacheKey& key, uint32_t hash) {
    LRUHandle** ptr = &_list[hash & (_length - 1)];

    while (*ptr != nullptr && ((*ptr)->hash != hash || key != (*ptr)->key())) {
        ptr = &(*ptr)->next_hash;
    }

    return ptr;
}

bool HandleTable::_resize() {
    uint32_t new_length = 4;

    while (new_length < _elems) {
        new_length *= 2;
    }

    auto** new_list = new (std::nothrow) LRUHandle*[new_length];

    if (nullptr == new_list) {
        LOG(FATAL) << "failed to malloc new hash list. new_length=" << new_length;
        return false;
    }

    memset(new_list, 0, sizeof(new_list[0]) * new_length);
    uint32_t count = 0;

    for (uint32_t i = 0; i < _length; i++) {
        LRUHandle* h = _list[i];

        while (h != nullptr) {
            LRUHandle* next = h->next_hash;
            uint32_t hash = h->hash;
            LRUHandle** ptr = &new_list[hash & (new_length - 1)];
            h->next_hash = *ptr;
            *ptr = h;
            h = next;
            count++;
        }
    }

    if (_elems != count) {
        delete[] new_list;
        LOG(FATAL) << "_elems not match new count. elems=" << _elems << ", count=" << count;
        return false;
    }

    delete[] _list;
    _list = new_list;
    _length = new_length;
    return true;
}

LRUCache::LRUCache() {
    // Make empty circular linked list
    _lru.next = &_lru;
    _lru.prev = &_lru;
}

LRUCache::~LRUCache() noexcept {
    prune();
}

bool LRUCache::_unref(LRUHandle* e) {
    DCHECK(e->refs > 0);
    e->refs--;
    return e->refs == 0;
}

void LRUCache::_lru_remove(LRUHandle* e) {
    e->next->prev = e->prev;
    e->prev->next = e->next;
    e->prev = e->next = nullptr;
}

void LRUCache::_lru_append(LRUHandle* list, LRUHandle* e) {
    // Make "e" newest entry by inserting just before *list
    e->next = list;
    e->prev = list->prev;
    e->prev->next = e;
    e->next->prev = e;
}

size_t LRUCache::set_capacity(size_t capacity) {
    std::vector<LRUHandle*> last_ref_list;
    {
        std::lock_guard l(_mutex);
        _capacity = capacity;
        _evict_from_lru(0, &last_ref_list);
    }

    size_t evicted = 0;
    for (auto entry : last_ref_list) {
        evicted += entry->charge;
        entry->free();
    }
    return evicted;
}

uint64_t LRUCache::get_lookup_count() const {
    std::lock_guard l(_mutex);
    return _lookup_count;
}

uint64_t LRUCache::get_hit_count() const {
    std::lock_guard l(_mutex);
    return _hit_count;
}

uint64_t LRUCache::get_insert_count() const {
    std::lock_guard l(_mutex);
    return _insert_count;
}

uint64_t LRUCache::get_insert_evict_count() const {
    std::lock_guard l(_mutex);
    return _insert_evict_count;
}

uint64_t LRUCache::get_release_evict_count() const {
    std::lock_guard l(_mutex);
    return _release_evict_count;
}

uint64_t LRUCache::get_evict_unused_count() const {
    std::lock_guard l(_mutex);
    return _evict_unused_count;
}

uint64_t LRUCache::get_usage() const {
    std::lock_guard l(_mutex);
    return _usage;
}

size_t LRUCache::get_capacity() const {
    std::lock_guard l(_mutex);
    return _capacity;
}

Cache::Handle* LRUCache::lookup(const CacheKey& key, uint32_t hash, bool is_read) {
    std::lock_guard l(_mutex);
    ++_lookup_count;
    LRUHandle* e = _table.lookup(key, hash);
    if (e != nullptr) {
        // we get it from _table, so in_cache must be true
        DCHECK(e->in_cache);
        if (e->refs == 1) {
            // only in LRU free list, remove it from list
            _lru_remove(e);
        }
        e->refs++;
        e->hit |= is_read;
        ++_hit_count;
    }
    return reinterpret_cast<Cache::Handle*>(e);
}

void LRUCache::release(Cache::Handle* handle) {
    if (handle == nullptr) {
        return;
    }
    auto* e = reinterpret_cast<LRUHandle*>(handle);
    bool last_ref = false;
    {
        std::lock_guard l(_mutex);
        last_ref = _unref(e);
        if (last_ref) {
            _usage -= e->charge;
        } else if (e->in_cache && e->refs == 1) {
            // only exists in cache
            if (_usage > _capacity) {
                // take this opportunity and remove the item
                _table.remove(e->key(), e->hash);
                e->in_cache = false;
                _unref(e);
                _usage -= e->charge;
                last_ref = true;
                // Track evictions caused by release
                ++_release_evict_count;
                if (!e->hit) {
                    ++_evict_unused_count;
                }
            } else {
                // put it to LRU free list
                _lru_append(&_lru, e);
            }
        }
    }

    // free handle out of mutex
    if (last_ref) {
        e->free();
    }
}

void LRUCache::touch(const CacheKey& key, uint32_t hash) {
    std::lock_guard l(_mutex);
    LRUHandle* e = _table.lookup(key, hash);
    if (e != nullptr && e->refs == 1) {
        DCHECK(e->in_cache);
        _lru_remove(e);
        _lru_append(&_lru, e);
    }
}

void LRUCache::_evict_from_lru(size_t charge, std::vector<LRUHandle*>* deleted) {
    LRUHandle* cur = &_lru;
    // 1. evict normal cache entries
    while (_usage + charge > _capacity && cur->next != &_lru) {
        LRUHandle* old = cur->next;
        if (old->priority == CachePriority::DURABLE) {
            cur = cur->next;
            continue;
        }
        _evict_one_entry(old);
        deleted->push_back(old);
    }
    // 2. evict durable cache entries if need
    while (_usage + charge > _capacity && _lru.next != &_lru) {
        LRUHandle* old = _lru.next;
        DCHECK(old->priority == CachePriority::DURABLE);
        _evict_one_entry(old);
        deleted->push_back(old);
    }
}

void LRUCache::_evict_one_entry(LRUHandle* e) {
    DCHECK(e->in_cache);
    DCHECK(e->refs == 1); // LRU list contains elements which may be evicted
    _lru_remove(e);
    _table.remove(e->key(), e->hash);
    e->in_cache = false;
    _unref(e);
    _usage -= e->charge;
    if (!e->hit) {
        ++_evict_unused_count;
    }
}

LRUHandle* LRUCache::_alloc_handle(const CacheKey& key, uint32_t hash, void* value, size_t value_size,
                                   void (*deleter)(const CacheKey& key, void* value), CachePriority priority) {
    size_t key_mem_size = sizeof(LRUHandle) - 1 + key.size();
    auto* e = reinterpret_cast<LRUHandle*>(malloc(key_mem_size));
    e->value = value;
    e->deleter = deleter;
    e->charge = value_size + key_mem_size;
    e->key_length = key.size();
    e->hash = hash;
    e->refs = 2; // one for the returned handle, one for LRUCache.
    e->next = e->prev = nullptr;
    e->in_cache = true;
    e->hit = false;
    e->priority = priority;
    e->value_size = value_size;
    memcpy(e->key_data, key.data(), key.size());
    return e;
}

void LRUCache::_insert_no_lock(LRUHandle* e, std::vector<LRUHandle*>* last_ref_list) {
    // Track insert count
    ++_insert_count;

    // Free the space following strict LRU policy until enough space
    // is freed or the lru list is empty
    size_t evicted_count_before = last_ref_list->size();
    _evict_from_lru(e->charge, last_ref_list);
    size_t evicted_count_after = last_ref_list->size();

    // Track evictions caused by insert
    if (evicted_count_after > evicted_count_before) {
        _insert_evict_count += (evicted_count_after - evicted_count_before);
    }

    // insert into the cache
    // note that the cache might get larger than its capacity if not enough
    // space was freed
    auto old = _table.insert(e);
    _usage += e->charge;
    if (old != nullptr) {
        old->in_cache = false;
        if (_unref(old)) {
            _usage -= old->charge;
            // old is on LRU because it's in cache and its reference count
            // was just 1 (Unref returned 0)
            _lru_remove(old);
            last_ref_list->push_back(old);
        }
    }
}

Cache::Handle* LRUCache::insert(const CacheKey& key, uint32_t hash, void* value, size_t value_size,
                                void (*deleter)(const CacheKey& key, void* value), CachePriority priority) {
    LRUHandle* e = _alloc_handle(key, hash, value, value_size, deleter, priority);
    std::vector<LRUHandle*> last_ref_list;
    {
        std::lock_guard l(_mutex);
        _insert_no_lock(e, &last_ref_list);
    }

    // we free the entries here outside of mutex for
    // performance reasons
    for (auto entry : last_ref_list) {
        entry->free();
    }

    return reinterpret_cast<Cache::Handle*>(e);
}

Cache::Handle* LRUCache::insert_no_evict(const CacheKey& key, uint32_t hash, void* value, size_t value_size,
                                         void (*deleter)(const CacheKey& key, void* value), CachePriority priority) {
    LRUHandle* e = _alloc_handle(key, hash, value, value_size, deleter, priority);
    bool fits = false;
    std::vector<LRUHandle*> last_ref_list;
    {
        std::lock_guard l(_mutex);
        // Checked under the same lock as the insert, so _insert_no_lock() below has nothing to evict.
        fits = _usage + e->charge <= _capacity;
        if (fits) {
            _insert_no_lock(e, &last_ref_list);
        }
    }

    if (!fits) {
        // Only the handle is ours to release; `value` still belongs to the caller.
        ::free(e);
        return nullptr;
    }
    for (auto entry : last_ref_list) {
        entry->free();
    }

    return reinterpret_cast<Cache::Handle*>(e);
}

Cache::Handle* LRUCache::insert_if_absent(const CacheKey& key, uint32_t hash, void* value, size_t value_size,
                                          void (*deleter)(const CacheKey& key, void* value), bool* inserted,
                                          CachePriority priority) {
    LRUHandle* e = _alloc_handle(key, hash, value, value_size, deleter, priority);
    LRUHandle* ret = nullptr;
    std::vector<LRUHandle*> last_ref_list;
    {
        std::lock_guard l(_mutex);
        LRUHandle* existing = _table.lookup(key, hash);
        if (existing != nullptr) {
            // we get it from _table, so in_cache must be true
            DCHECK(existing->in_cache);
            if (existing->refs == 1) {
                // only in LRU free list, remove it from list
                _lru_remove(existing);
            }
            existing->refs++;
            existing->hit = true;
            ret = existing;
        } else {
            _insert_no_lock(e, &last_ref_list);
            ret = e;
        }
    }

    *inserted = (ret == e);
    if (!*inserted) {
        // Only the handle is ours to release; `value` still belongs to the caller.
        ::free(e);
    }
    for (auto entry : last_ref_list) {
        entry->free();
    }

    return reinterpret_cast<Cache::Handle*>(ret);
}

bool LRUCache::replace_if(const CacheKey& key, uint32_t hash, void* value, size_t value_size,
                          void (*deleter)(const CacheKey& key, void* value),
                          bool (*pred)(void* old_value, const void* ctx), const void* ctx, CachePriority priority) {
    auto* replacement = _alloc_handle(key, hash, value, value_size, deleter, priority);
    std::vector<LRUHandle*> last_ref_list;
    bool replaced = false;
    {
        std::lock_guard l(_mutex);
        auto* old = _table.lookup(key, hash);
        if (old != nullptr && (pred == nullptr || pred(old->value, ctx))) {
            _table.remove(key, hash);
            old->in_cache = false;
            if (_unref(old)) {
                _usage -= old->charge;
                _lru_remove(old);
                last_ref_list.push_back(old);
            }
            // Reclaim the old cache reference before applying the new charge. A
            // same-sized replacement must not evict unrelated entries to fit both.
            // Pinned old handles retain their charge until their final release.
            _insert_no_lock(replacement, &last_ref_list);
            replaced = true;
        }
    }
    for (auto* entry : last_ref_list) {
        entry->free();
    }
    if (replaced) {
        // Drop the temporary caller reference created by _alloc_handle. release()
        // also runs any resulting deleter outside the shard lock.
        release(reinterpret_cast<Cache::Handle*>(replacement));
    } else {
        // The cache never adopted value; only its unused handle belongs to us.
        ::free(replacement);
    }
    return replaced;
}

void LRUCache::_update_charge_no_lock(LRUHandle* e, size_t new_value_size, std::vector<LRUHandle*>* last_ref_list) {
    const size_t new_charge = new_value_size + sizeof(LRUHandle) - 1 + e->key_length;
    _usage = _usage - e->charge + new_charge;
    e->charge = new_charge;
    e->value_size = new_value_size;
    // An entry whose size just changed is being actively populated, so refresh it to
    // the MRU end. This matches the old "re-insert to update the charge" behaviour and
    // keeps the eviction below from picking `e` itself unless `e` alone is over capacity.
    if (e->refs == 1) {
        _lru_remove(e);
        _lru_append(&_lru, e);
    }
    if (_usage > _capacity) {
        _evict_from_lru(0, last_ref_list);
    }
}

bool LRUCache::update_charge_if(const CacheKey& key, uint32_t hash, size_t new_value_size,
                                bool (*pred)(void* value, const void* ctx), const void* ctx) {
    std::vector<LRUHandle*> last_ref_list;
    bool updated = false;
    {
        std::lock_guard l(_mutex);
        LRUHandle* e = _table.lookup(key, hash);
        if (e != nullptr && (pred == nullptr || pred(e->value, ctx))) {
            _update_charge_no_lock(e, new_value_size, &last_ref_list);
            // `e` may have been evicted by the call above, do not touch it again.
            updated = true;
        }
    }
    for (auto entry : last_ref_list) {
        entry->free();
    }
    return updated;
}

void LRUCache::erase(const CacheKey& key, uint32_t hash) {
    LRUHandle* e = nullptr;
    bool last_ref = false;
    {
        std::lock_guard l(_mutex);
        e = _table.remove(key, hash);
        if (e != nullptr) {
            last_ref = _unref(e);
            if (last_ref) {
                _usage -= e->charge;
                if (e->in_cache) {
                    // locate in free list
                    _lru_remove(e);
                }
            }
            e->in_cache = false;
        }
    }
    // free handle out of mutex, when last_ref is true, e must not be nullptr
    if (last_ref) {
        e->free();
    }
}

int LRUCache::prune() {
    std::vector<LRUHandle*> last_ref_list;
    {
        std::lock_guard l(_mutex);
        while (_lru.next != &_lru) {
            LRUHandle* old = _lru.next;
            DCHECK(old->in_cache);
            DCHECK(old->refs == 1); // LRU list contains elements which may be evicted
            _lru_remove(old);
            _table.remove(old->key(), old->hash);
            old->in_cache = false;
            _unref(old);
            _usage -= old->charge;
            last_ref_list.push_back(old);
        }
    }
    for (auto entry : last_ref_list) {
        entry->free();
    }
    return last_ref_list.size();
}

inline uint32_t ShardedLRUCache::_hash_slice(const CacheKey& s) {
    return s.hash(s.data(), s.size(), 0);
}

uint32_t ShardedLRUCache::_shard(uint32_t hash) {
    return hash >> (32 - kNumShardBits);
}

ShardedLRUCache::ShardedLRUCache(size_t capacity) : _capacity(capacity) {
    const size_t per_shard = (_capacity + (kNumShards - 1)) / kNumShards;
    for (auto& _shard : _shards) {
        _shard.set_capacity(per_shard);
    }
}

size_t ShardedLRUCache::_set_capacity(size_t capacity) {
    const size_t per_shard = (capacity + (kNumShards - 1)) / kNumShards;
    size_t evicted = 0;
    for (auto& _shard : _shards) {
        evicted += _shard.set_capacity(per_shard);
    }
    _capacity = capacity;
    return evicted;
}

size_t ShardedLRUCache::set_capacity(size_t capacity) {
    // Maybe multi client try to set capactity, we protect it using mutex.
    std::lock_guard l(_mutex);
    return _set_capacity(capacity);
}

bool ShardedLRUCache::adjust_capacity(int64_t delta, size_t min_capacity) {
    std::lock_guard l(_mutex);
    int64_t new_capacity = _capacity + delta;
    if (new_capacity < static_cast<int64_t>(min_capacity)) {
        return false;
    }
    _set_capacity(new_capacity);
    return true;
}

Cache::Handle* ShardedLRUCache::insert(const CacheKey& key, void* value, size_t value_size,
                                       void (*deleter)(const CacheKey& key, void* value), CachePriority priority) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].insert(key, hash, value, value_size, deleter, priority);
}

Cache::Handle* ShardedLRUCache::insert_no_evict(const CacheKey& key, void* value, size_t value_size,
                                                void (*deleter)(const CacheKey& key, void* value),
                                                CachePriority priority) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].insert_no_evict(key, hash, value, value_size, deleter, priority);
}

Cache::Handle* ShardedLRUCache::insert_if_absent(const CacheKey& key, void* value, size_t value_size,
                                                 void (*deleter)(const CacheKey& key, void* value), bool* inserted,
                                                 CachePriority priority) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].insert_if_absent(key, hash, value, value_size, deleter, inserted, priority);
}

bool ShardedLRUCache::replace_if(const CacheKey& key, void* value, size_t value_size,
                                 void (*deleter)(const CacheKey& key, void* value),
                                 bool (*pred)(void* old_value, const void* ctx), const void* ctx,
                                 CachePriority priority) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].replace_if(key, hash, value, value_size, deleter, pred, ctx, priority);
}

bool ShardedLRUCache::update_charge_if(const CacheKey& key, size_t new_value_size,
                                       bool (*pred)(void* value, const void* ctx), const void* ctx) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].update_charge_if(key, hash, new_value_size, pred, ctx);
}

Cache::Handle* ShardedLRUCache::lookup(const CacheKey& key) {
    const uint32_t hash = _hash_slice(key);
    return _shards[_shard(hash)].lookup(key, hash);
}

bool ShardedLRUCache::contains(const CacheKey& key) {
    const uint32_t hash = _hash_slice(key);
    auto& shard = _shards[_shard(hash)];
    auto* handle = shard.lookup(key, hash, false);
    shard.release(handle);
    return handle != nullptr;
}

void ShardedLRUCache::release(Handle* handle) {
    auto* h = reinterpret_cast<LRUHandle*>(handle);
    _shards[_shard(h->hash)].release(handle);
}

void ShardedLRUCache::touch(const CacheKey& key) {
    const uint32_t hash = _hash_slice(key);
    _shards[_shard(hash)].touch(key, hash);
}

void ShardedLRUCache::erase(const CacheKey& key) {
    const uint32_t hash = _hash_slice(key);
    _shards[_shard(hash)].erase(key, hash);
}

void* ShardedLRUCache::value(Handle* handle) {
    return reinterpret_cast<LRUHandle*>(handle)->value;
}

Slice ShardedLRUCache::value_slice(Handle* handle) {
    auto lru_handle = reinterpret_cast<LRUHandle*>(handle);
    return {(char*)lru_handle->value, lru_handle->value_size};
}

uint64_t ShardedLRUCache::new_id() {
    std::lock_guard l(_mutex);
    return ++(_last_id);
}

size_t ShardedLRUCache::_get_stat(uint64_t (LRUCache::*mem_fun)() const) const {
    uint64_t n = 0;
    for (auto& shard : _shards) {
        n += (shard.*mem_fun)();
    }
    return static_cast<size_t>(n);
}

size_t ShardedLRUCache::get_capacity() const {
    std::lock_guard l(_mutex);
    return _capacity;
}

void ShardedLRUCache::prune() {
    int num_prune = 0;
    for (auto& _shard : _shards) {
        num_prune += _shard.prune();
    }
    VLOG(7) << "Successfully prune cache, clean " << num_prune << " entries.";
}

std::vector<size_t> ShardedLRUCache::get_shard_memory_usages() const {
    std::vector<size_t> usages;
    usages.reserve(kNumShards);
    for (const auto& shard : _shards) {
        usages.push_back(static_cast<size_t>(shard.get_usage()));
    }
    return usages;
}

size_t ShardedLRUCache::get_memory_usage() const {
    return _get_stat(&LRUCache::get_usage);
}

size_t ShardedLRUCache::get_lookup_count() const {
    uint64_t total = 0;
    for (auto& shard : _shards) {
        total += shard.get_lookup_count();
    }
    return static_cast<size_t>(total);
}

size_t ShardedLRUCache::get_hit_count() const {
    uint64_t total = 0;
    for (auto& shard : _shards) {
        total += shard.get_hit_count();
    }
    return static_cast<size_t>(total);
}

size_t ShardedLRUCache::get_insert_count() const {
    return _get_stat(&LRUCache::get_insert_count);
}

size_t ShardedLRUCache::get_insert_evict_count() const {
    return _get_stat(&LRUCache::get_insert_evict_count);
}

size_t ShardedLRUCache::get_release_evict_count() const {
    return _get_stat(&LRUCache::get_release_evict_count);
}

size_t ShardedLRUCache::get_evict_unused_count() const {
    return _get_stat(&LRUCache::get_evict_unused_count);
}

void ShardedLRUCache::get_cache_status(rapidjson::Document* document) {
    size_t shard_count = sizeof(_shards) / sizeof(LRUCache);

    for (uint32_t i = 0; i < shard_count; ++i) {
        size_t capacity = _shards[i].get_capacity();
        size_t usage = _shards[i].get_usage();
        rapidjson::Value shard_info(rapidjson::kObjectType);
        shard_info.AddMember("capacity", static_cast<double>(capacity), document->GetAllocator());
        shard_info.AddMember("usage", static_cast<double>(usage), document->GetAllocator());

        float usage_ratio = 0.0f;

        if (0 != capacity) {
            usage_ratio = static_cast<float>(usage) / static_cast<float>(capacity);
        }

        shard_info.AddMember("usage_ratio", usage_ratio, document->GetAllocator());

        size_t lookup_count = _shards[i].get_lookup_count();
        size_t hit_count = _shards[i].get_hit_count();
        shard_info.AddMember("lookup_count", static_cast<double>(lookup_count), document->GetAllocator());
        shard_info.AddMember("hit_count", static_cast<double>(hit_count), document->GetAllocator());

        float hit_ratio = 0.0f;

        if (0 != lookup_count) {
            hit_ratio = static_cast<float>(hit_count) / static_cast<float>(lookup_count);
        }

        shard_info.AddMember("hit_ratio", hit_ratio, document->GetAllocator());
        document->PushBack(shard_info, document->GetAllocator());
    }
}

Cache* new_lru_cache(size_t capacity) {
    return new ShardedLRUCache(capacity);
}

} // namespace starrocks
