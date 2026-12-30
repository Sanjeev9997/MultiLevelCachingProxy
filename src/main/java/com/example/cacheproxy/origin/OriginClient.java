package com.example.cacheproxy.origin;

import com.example.cacheproxy.cache.CachedResponse;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.netty.handler.codec.Headers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;

@Component
public class OriginClient {
    private final WebClient client= WebClient.builder().build();
    private final String baseUrl;
    private final CircuitBreaker breaker = CircuitBreaker.of("origin",
            CircuitBreakerConfig.custom()
                    .slidingWindowSize(20)
                    .failureRateThreshold(50)
                    .waitDurationInOpenState(Duration.ofSeconds(10))
                    .build());
    public OriginClient(@Value("${proxy.origin-url}") String baseUrl){
        this.baseUrl=baseUrl;
    }

    public Mono<CachedResponse> fetch(String pathAndQuery){
        return client.get()
                .uri(URI.create(baseUrl+pathAndQuery))
                .exchangeToMono(res -> res.statusCode().is5xxServerError()
                        ? res.createError()
                        : res.toEntity(byte[].class))
                .timeout(Duration.ofSeconds(2))
                .transformDeferred(CircuitBreakerOperator.of(breaker))
                .onErrorMap(CallNotPermittedException.class,
                        e -> new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE))
                .map(e->{
                    HttpHeaders h=e.getHeaders();
                    String cc=String.valueOf(h.getCacheControl()).toLowerCase();
                    boolean cacheable=e.getStatusCode().value()==200
                            && h.getFirst(HttpHeaders.SET_COOKIE)==null
                            && !cc.contains("private")
                            && !cc.contains("no-store")
                            && !cc.contains("no-cache");
                    String type=h.getFirst(HttpHeaders.CONTENT_TYPE);
                    return new CachedResponse(
                            e.getStatusCode().value(),
                            type!=null?type:"application/octet-stream",
                            e.getBody()!=null?e.getBody():new byte[0],
                            cacheable
                    );
                });
    }
}
