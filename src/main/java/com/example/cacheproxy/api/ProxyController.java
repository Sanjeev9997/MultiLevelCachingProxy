package com.example.cacheproxy.api;


import com.example.cacheproxy.cache.CachedResponse;
import com.example.cacheproxy.cache.L1Cache;
import com.example.cacheproxy.cache.RedisL2Cache;
import com.example.cacheproxy.load.DistributedLoader;
import com.example.cacheproxy.origin.OriginClient;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

@RestController
public class ProxyController {

    @Autowired
    private MeterRegistry metrics;

    private final L1Cache l1;
    private final OriginClient origin;
    private final RedisL2Cache l2;
    private final ConcurrentHashMap<String, Mono<CachedResponse>> inFlight =
            new ConcurrentHashMap<>();
    @Value("${proxy.beta}")
    private double beta;
    private final DistributedLoader loader;
    private final java.util.Set<String> refreshing = ConcurrentHashMap.newKeySet();
    public ProxyController(L1Cache l1,RedisL2Cache l2, OriginClient origin,DistributedLoader loader) {
        this.l1 = l1;
        this.loader=loader;
        this.origin = origin;
        this.l2=l2;
    }

    @GetMapping("/api/**")
    public Mono<ResponseEntity<byte[]>> proxy(ServerWebExchange exchange) {
        var uri = exchange.getRequest().getURI();
        String path = uri.getRawPath().substring("/api".length());
        String key = uri.getRawQuery() == null ? path : path + "?" + uri.getRawQuery();

        return Mono.defer(() -> l1.get(key)
                .map(hit -> Mono.just(serve(key, hit, "HIT-L1")))
                .orElseGet(() -> l2.get(key)
                        .map(hit -> {
                            l1.put(key, hit);
                            return serve(key, hit, "HIT-L2");
                        })
                        .switchIfEmpty(Mono.defer(() -> loadFromOrigin(key)))));
    }
    @DeleteMapping("/api/**")
    public Mono<ResponseEntity<Void>> purge(ServerWebExchange exchange){
        var uri=exchange.getRequest().getURI();
        String path=uri.getRawPath().substring("/api".length());
        String key=uri.getRawQuery()==null?path:path+"?"+uri.getRawQuery();
        return l2.purge(key)
                .then(Mono.fromSupplier(()->{
                    l1.evict(key);
                    return ResponseEntity.noContent().build();
                }));
    }
    private ResponseEntity<byte[]> reply(CachedResponse r, String cacheStatus) {
        metrics.counter("proxy.requests", "result", cacheStatus).increment();
        return ResponseEntity.status(r.status())
                .header("Content-Type", r.contentType())
                .header("X-Cache", cacheStatus)
                .body(r.body());
    }
    private ResponseEntity<byte[]> serve(String key, CachedResponse hit, String status) {
        if (hit.shouldRefresh(beta) && refreshing.add(key)) {
            loader.refresh(key, hit)
                    .doFinally(s -> refreshing.remove(key))
                    .subscribe(null, e -> System.err.println("Refresh failed: " + e));
        }
        return reply(hit, status);
    }
    private Mono<ResponseEntity<byte[]>> loadFromOrigin(String key) {
        return inFlight.computeIfAbsent(key, k ->
                        loader.load(k)
                                .timeout(Duration.ofSeconds(5))
                                .doOnError(e -> System.err.println("Load failed for " + k + ": " + e))
                                .doFinally(signal -> inFlight.remove(k))
                                .cache())
                .map(r -> reply(r, "MISS"));
    }
}