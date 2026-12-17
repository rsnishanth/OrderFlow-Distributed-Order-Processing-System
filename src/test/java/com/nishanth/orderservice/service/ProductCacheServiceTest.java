package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.dto.ProductResponse;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@ExtendWith(MockitoExtension.class)
class ProductCacheServiceTest {

    private static final Duration TTL = Duration.ofMinutes(5);

    @Mock
    private RedisTemplate<String, ProductResponse> productRedisTemplate;

    @Mock
    private ValueOperations<String, ProductResponse> valueOperations;

    private ProductCacheService productCacheService;

    @BeforeEach
    void setUp() {
        productCacheService = new ProductCacheService(productRedisTemplate, "products", TTL, true);
    }

    @Test
    void get_whenPresentInRedis_returnsHit() {
        ProductResponse expected = new ProductResponse("prod-1", 42);
        when(productRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("products::prod-1")).thenReturn(expected);

        ProductCacheService.CacheLookup lookup = productCacheService.get("prod-1");

        assertThat(lookup.isHit()).isTrue();
        assertThat(lookup.value()).isEqualTo(expected);
    }

    @Test
    void get_whenMissingInRedis_returnsMiss() {
        when(productRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("products::prod-1")).thenReturn(null);

        ProductCacheService.CacheLookup lookup = productCacheService.get("prod-1");

        assertThat(lookup.isMiss()).isTrue();
        assertThat(lookup.value()).isNull();
    }

    @Test
    void get_whenRedisThrows_returnsUnavailableWithoutPropagating() {
        when(productRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("products::prod-1"))
                .thenThrow(new RedisConnectionFailureException("Redis unreachable"));

        ProductCacheService.CacheLookup lookup = productCacheService.get("prod-1");

        assertThat(lookup.status()).isEqualTo(ProductCacheService.CacheLookup.Status.UNAVAILABLE);
        assertThat(lookup.isHit()).isFalse();
        assertThat(lookup.isMiss()).isFalse();
    }

    @Test
    void put_writesValueWithConfiguredTtl() {
        ProductResponse response = new ProductResponse("prod-1", 10);
        when(productRedisTemplate.opsForValue()).thenReturn(valueOperations);

        productCacheService.put("prod-1", response);

        verify(valueOperations).set("products::prod-1", response, TTL);
    }

    @Test
    void put_whenRedisThrows_swallowsException() {
        ProductResponse response = new ProductResponse("prod-1", 10);
        when(productRedisTemplate.opsForValue()).thenReturn(valueOperations);
        doThrow(new RedisConnectionFailureException("Redis unreachable"))
                .when(valueOperations).set("products::prod-1", response, TTL);

        assertThatCode(() -> productCacheService.put("prod-1", response))
                .doesNotThrowAnyException();
    }

    @Test
    void evict_deletesPrefixedKey() {
        productCacheService.evict("prod-1");

        verify(productRedisTemplate).delete("products::prod-1");
    }

    @Test
    void evict_whenRedisThrows_swallowsException() {
        doThrow(new RedisConnectionFailureException("Redis unreachable"))
                .when(productRedisTemplate).delete("products::prod-1");

        assertThatCode(() -> productCacheService.evict("prod-1"))
                .doesNotThrowAnyException();
    }

    @Test
    void evictAfterCommit_whenTransactionActive_defersEvictionUntilAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            productCacheService.evictAfterCommit("prod-1");

            verify(productRedisTemplate, never()).delete("products::prod-1");

            for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
                synchronization.afterCommit();
            }

            verify(productRedisTemplate).delete("products::prod-1");
        } finally {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    void whenCacheDisabled_getPutAndEvictSkipRedis() {
        ProductCacheService disabledCache = new ProductCacheService(productRedisTemplate, "products", TTL, false);

        ProductCacheService.CacheLookup lookup = disabledCache.get("prod-1");
        disabledCache.put("prod-1", new ProductResponse("prod-1", 10));
        disabledCache.evict("prod-1");
        disabledCache.evictAfterCommit("prod-1");

        assertThat(lookup.status()).isEqualTo(ProductCacheService.CacheLookup.Status.UNAVAILABLE);
        verifyNoInteractions(productRedisTemplate);
    }
}
