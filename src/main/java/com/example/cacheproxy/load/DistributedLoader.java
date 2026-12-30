package com.example.cacheproxy.load;

import com.example.cacheproxy.cache.CachedResponse;
import com.example.cacheproxy.cache.L1Cache;
import com.example.cacheproxy.cache.RedisL2Cache;
import com.example.cacheproxy.origin.OriginClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

@Component
public class DistributedLoader {
    private static final Duration LOCK_TTL = Duration.ofSeconds(3);
    private static final Duration WAIT = Duration.ofMillis(50);
    private static final int MAX_ATTEMPTS = 50;
    private static final RedisScript<Long> UNLOCK = RedisScript.of(
            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('del', KEYS[1]) else return 0 end", Long.class);
    private final L1Cache l1;
    private final RedisL2Cache l2;
    private final OriginClient origin;
    private final ReactiveStringRedisTemplate redis;
    @Value("${proxy.soft-ttl}")
    private Duration softTtl;
    public DistributedLoader(L1Cache l1, RedisL2Cache l2, OriginClient origin,
                             ReactiveStringRedisTemplate redis) {
        this.l1 = l1;
        this.l2 = l2;
        this.origin = origin;
        this.redis = redis;
    }
    public Mono<CachedResponse> load(String key){
        return attempt(key,0)
                .doOnNext(r->{if (r.cacheable()) l1.put(key,r);});
    }
    private Mono<CachedResponse> attempt(String key,int n){
        String lockKey = "lock:" + key;
        String token = UUID.randomUUID().toString();
        return redis.opsForValue().setIfAbsent(lockKey,token,LOCK_TTL)
                .timeout(Duration.ofMillis(200))
                .onErrorReturn(true)
                .flatMap(acquired->{
                    if(acquired)
                    {
                        return l2.get(key)
                                .switchIfEmpty(Mono.defer(()->fetchAndStore(key)))
                                .flatMap(r->unlock(lockKey,token).thenReturn(r))
                                .onErrorResume(e->unlock(lockKey,token)
                                        .then(Mono.<CachedResponse>error(e))
                                );
                    }
                    if (n >= MAX_ATTEMPTS) {
                        return Mono.<CachedResponse>error(
                                new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE));
                    }
                    return Mono.delay(WAIT)
                            .then(l2.get(key))
                            .switchIfEmpty(Mono.defer(()->attempt(key,n+1)));
                });

    }
    private Mono<CachedResponse> fetchAndStore(String key) {
        return l2.version(key).flatMap(version -> {
            long start = System.currentTimeMillis();
            return origin.fetch(key).flatMap(r -> {
                if (!r.cacheable()) return Mono.just(r);
                long now = System.currentTimeMillis();
                var entry = r.withExpiry(now + softTtl.toMillis(), now - start);
                return l2.put(key, entry, version)
                        .map(stored -> stored ? entry
                                : new CachedResponse(r.status(), r.contentType(), r.body(), false));
            });
        });
    }
    private Mono<Void> unlock(String lockKey,String token){
        return redis.execute(UNLOCK, List.of(lockKey), List.of(token))
                .then()
                .timeout(Duration.ofMillis(200))
                .onErrorResume(e -> Mono.empty());
    }
    public Mono<Void> refresh(String key, CachedResponse old) {
        String lockKey = "lock:" + key;
        String token = UUID.randomUUID().toString();
        return redis.opsForValue().setIfAbsent(lockKey, token, LOCK_TTL)
                .filter(Boolean::booleanValue)
                .flatMap(x -> l2.get(key)
                        .filter(c -> c.softExpiry() > old.softExpiry()) // already refreshed
                        .switchIfEmpty(Mono.defer(() -> fetchAndStore(key)))
                        .doOnNext(r -> { if (r.cacheable()) l1.put(key, r); })
                        .then(unlock(lockKey, token))
                        .onErrorResume(e -> unlock(lockKey, token).then(Mono.error(e))));
    }
}
