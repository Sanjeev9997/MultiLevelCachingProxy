package com.example.cacheproxy.cache;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Base64;
import java.util.List;

@Component
public class RedisL2Cache {
    private static final Duration TIMEOUT=Duration.ofMillis(200);
    private final ReactiveStringRedisTemplate redis;
    private final Duration ttl;

    public RedisL2Cache(ReactiveStringRedisTemplate redis, @Value("${proxy.l2.ttl}") Duration ttl){
        this.redis=redis;
        this.ttl=ttl;
    }

    public Mono<CachedResponse> get(String key){
        return redis.opsForValue().get("cache:v2:" + key)
                .map(this::decode)
                .timeout(TIMEOUT)
                .doOnError(e -> System.err.println("L2 get failed for " + key + ": " + e))
                .onErrorResume(e -> Mono.empty());
    }

    private static final RedisScript<Long> PUT = RedisScript.of(
            "if (redis.call('get', KEYS[2]) or '0') == ARGV[2] then "
                    + "redis.call('set', KEYS[1], ARGV[1], 'PX', ARGV[3]) return 1 end "
                    + "return 0", Long.class);

    private static final RedisScript<Long> PURGE = RedisScript.of(
            "redis.call('incr', KEYS[2]) redis.call('expire', KEYS[2], 3600) "
                    + "redis.call('del', KEYS[1]) "
                    + "return redis.call('publish', 'cache-invalidate', ARGV[1])", Long.class);

    public Mono<String> version(String key) {
        return redis.opsForValue().get("ver:" + key)
                .defaultIfEmpty("0")
                .timeout(TIMEOUT)
                .onErrorReturn("0");
    }

    public Mono<Boolean> put(String key, CachedResponse r, String version) {
        String value = r.status() + "\n" + r.contentType() + "\n"
                + r.softExpiry() + "\n" + r.deltaMs() + "\n"
                + Base64.getEncoder().encodeToString(r.body());
        return redis.execute(PUT, List.of("cache:v2:" + key, "ver:" + key),
                        List.of(value, version, String.valueOf(ttl.toMillis())))
                .next()
                .map(n -> n == 1)
                .timeout(TIMEOUT)
                .onErrorReturn(true); // Redis down: still allow L1
    }

    public Mono<Void> purge(String key) {
        return redis.execute(PURGE, List.of("cache:v2:" + key, "ver:" + key), List.of(key))
                .then();
    }
    private CachedResponse decode(String value) {
        String[] p = value.split("\n", 5);
        return new CachedResponse(Integer.parseInt(p[0]), p[1],
                Base64.getDecoder().decode(p[4]), true,
                Long.parseLong(p[2]), Long.parseLong(p[3]));
    }
}
