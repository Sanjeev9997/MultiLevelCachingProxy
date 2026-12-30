package com.example.cacheproxy.invalidation;


import com.example.cacheproxy.cache.L1Cache;
import jakarta.annotation.PostConstruct;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.util.retry.Retry;

import java.time.Duration;

@Component
public class InvalidationListener {
    private final ReactiveStringRedisTemplate redis;
    private final L1Cache l1;

    public InvalidationListener(ReactiveStringRedisTemplate redis,L1Cache l1){
        this.redis=redis;
        this.l1=l1;
    }

    @PostConstruct
    void Listen(){
        redis.listenToChannel("cache-invalidate")
                .doOnNext(m->l1.evict(m.getMessage()))
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(30)))
                .subscribe();
    }
}
