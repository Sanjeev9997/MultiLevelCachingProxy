package com.example.cacheproxy.origin;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
public class SubOriginController {
    private final AtomicInteger calls=new AtomicInteger();

    @GetMapping("/origin/products/{id}")
    public Mono<Map<String,Object>> product(@PathVariable String id){
        calls.incrementAndGet();
        if (id.startsWith("fail")) {
            return Mono.error(new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.INTERNAL_SERVER_ERROR));
        }
        return Mono.delay(Duration.ofMillis(200))
                .map(t->Map.<String,Object>of("id",id,"name","product"+id));
    }

    @GetMapping("/origin/calls")
    public int calls(){
        return calls.get();
    }
}
