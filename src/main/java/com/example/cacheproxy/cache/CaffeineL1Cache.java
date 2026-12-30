package com.example.cacheproxy.cache;


import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;

@Component
public class CaffeineL1Cache implements L1Cache {
    private final Cache<String, CachedResponse> cache;

    public CaffeineL1Cache(@Value("${proxy.l1.ttl}") Duration ttl,
                           @Value("${proxy.l1.max-bytes}") long maxBytes) {
        this.cache = Caffeine.newBuilder()
                .maximumWeight(maxBytes)
                .weigher((String k, CachedResponse v) -> k.length() + v.body().length)
                .expireAfterWrite(ttl)
                .recordStats()
                .build();
    }

    @Override
    public Optional<CachedResponse> get(String key) {
        return Optional.ofNullable(cache.getIfPresent(key));
    }

    @Override
    public void put(String key, CachedResponse value) {
        cache.put(key, value);
    }

    @Override
    public void evict(String key) {
        cache.invalidate(key);
    }
}