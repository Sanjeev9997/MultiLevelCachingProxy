package com.example.cacheproxy.cache;

import java.util.concurrent.ThreadLocalRandom;

public record CachedResponse(int status, String contentType, byte[] body,
                             boolean cacheable, long softExpiry, long deltaMs) {

    public CachedResponse(int status, String contentType, byte[] body, boolean cacheable) {
        this(status, contentType, body, cacheable, 0, 0);
    }

    public CachedResponse withExpiry(long expiry, long delta) {
        return new CachedResponse(status, contentType, body, cacheable, expiry, delta);
    }

    public boolean shouldRefresh(double beta) {
        double r = 1.0 - ThreadLocalRandom.current().nextDouble();
        return System.currentTimeMillis() - deltaMs * beta * Math.log(r) >= softExpiry;
    }
}