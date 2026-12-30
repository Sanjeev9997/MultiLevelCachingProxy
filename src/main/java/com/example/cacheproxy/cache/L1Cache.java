package com.example.cacheproxy.cache;

import java.util.Optional;

public interface L1Cache {
    Optional<CachedResponse> get(String key);
    void put(String key,CachedResponse value);
    void evict(String key);
}
