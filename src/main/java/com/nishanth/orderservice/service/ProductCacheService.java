package com.nishanth.orderservice.service;

import com.nishanth.orderservice.config.RedisConfig;
import com.nishanth.orderservice.dto.ProductResponse;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class ProductCacheService {

    private static final Logger log = LoggerFactory.getLogger(ProductCacheService.class);

    public record CacheLookup(Status status, ProductResponse value) {

        public enum Status {
            HIT,
            MISS,
            UNAVAILABLE
        }

        public static CacheLookup hit(ProductResponse value) {
            return new CacheLookup(Status.HIT, value);
        }

        public static CacheLookup miss() {
            return new CacheLookup(Status.MISS, null);
        }

        public static CacheLookup unavailable() {
            return new CacheLookup(Status.UNAVAILABLE, null);
        }

        public boolean isHit() {
            return status == Status.HIT && value != null;
        }

        public boolean isMiss() {
            return status == Status.MISS;
        }
    }

    private final RedisTemplate<String, ProductResponse> productRedisTemplate;
    private final String cacheName;
    private final Duration productTtl;
    private final boolean cacheEnabled;

    public ProductCacheService(
            RedisTemplate<String, ProductResponse> productRedisTemplate,
            @Value("${app.cache.product-cache-name:" + RedisConfig.DEFAULT_PRODUCT_CACHE_NAME + "}") String cacheName,
            @Value("${app.cache.product-ttl:5m}") Duration productTtl,
            @Value("${app.cache.enabled:true}") boolean cacheEnabled) {
        this.productRedisTemplate = productRedisTemplate;
        this.cacheName = cacheName;
        this.productTtl = productTtl;
        this.cacheEnabled = cacheEnabled;
    }

    public String keyFor(String productId) {
        return cacheName + "::" + productId;
    }

    public CacheLookup get(String productId) {
        if (!cacheEnabled) {
            return CacheLookup.unavailable();
        }
        String key = keyFor(productId);
        try {
            ProductResponse cached = productRedisTemplate.opsForValue().get(key);
            if (cached != null) {
                return CacheLookup.hit(cached);
            }
            return CacheLookup.miss();
        } catch (RuntimeException ex) {
            log.warn("Redis cache read failed for key={}, falling back to PostgreSQL: {}", key, ex.getMessage());
            return CacheLookup.unavailable();
        }
    }

    public void put(String productId, ProductResponse value) {
        if (!cacheEnabled || value == null) {
            return;
        }
        String key = keyFor(productId);
        try {
            productRedisTemplate.opsForValue().set(key, value, productTtl);
        } catch (RuntimeException ex) {
            log.warn("Redis cache write failed for key={}: {}", key, ex.getMessage());
        }
    }

    public void evict(String productId) {
        if (!cacheEnabled) {
            return;
        }
        String key = keyFor(productId);
        try {
            productRedisTemplate.delete(key);
        } catch (RuntimeException ex) {
            log.warn("Redis cache eviction failed for key={}: {}", key, ex.getMessage());
        }
    }

    public void evictAfterCommit(String productId) {
        if (!cacheEnabled) {
            return;
        }
        if (TransactionSynchronizationManager.isSynchronizationActive()
                && TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    evict(productId);
                }
            });
            return;
        }
        evict(productId);
    }
}
