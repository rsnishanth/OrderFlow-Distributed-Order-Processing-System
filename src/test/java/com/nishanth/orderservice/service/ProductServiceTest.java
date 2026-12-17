package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.dto.ProductResponse;
import com.nishanth.orderservice.exception.ProductNotFoundException;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.repository.InventoryRepository;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ProductServiceTest {

    @Mock
    private InventoryRepository inventoryRepository;

    @Mock
    private ProductCacheService productCacheService;

    private ProductService productService;

    @BeforeEach
    void setUp() {
        productService = new ProductService(inventoryRepository, productCacheService);
    }

    @Test
    void getProduct_onCacheHit_returnsCachedProductAndSkipsDatabase() {
        ProductResponse cached = new ProductResponse("prod-1", 15);
        when(productCacheService.get("prod-1")).thenReturn(ProductCacheService.CacheLookup.hit(cached));

        ProductResponse result = productService.getProduct("prod-1");

        assertThat(result).isEqualTo(cached);
        verifyNoInteractions(inventoryRepository);
        verify(productCacheService, never()).put(any(), any());
    }

    @Test
    void getProduct_onCacheMiss_readsDatabaseAndPopulatesCache() {
        when(productCacheService.get("prod-1")).thenReturn(ProductCacheService.CacheLookup.miss());
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(new Inventory("prod-1", 20)));

        ProductResponse result = productService.getProduct("prod-1");

        ProductResponse expected = new ProductResponse("prod-1", 20);
        assertThat(result).isEqualTo(expected);
        verify(inventoryRepository).findById("prod-1");
        verify(productCacheService).put("prod-1", expected);
    }

    @Test
    void getProduct_whenCacheUnavailable_fallsBackToDatabaseWithoutPopulatingCache() {
        when(productCacheService.get("prod-1")).thenReturn(ProductCacheService.CacheLookup.unavailable());
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(new Inventory("prod-1", 12)));

        ProductResponse result = productService.getProduct("prod-1");

        assertThat(result).isEqualTo(new ProductResponse("prod-1", 12));
        verify(inventoryRepository).findById("prod-1");
        verify(productCacheService, never()).put(any(), any());
    }

    @Test
    void getProduct_whenMissingInDatabase_throwsProductNotFoundAndDoesNotCache() {
        when(productCacheService.get("missing-prod")).thenReturn(ProductCacheService.CacheLookup.miss());
        when(inventoryRepository.findById("missing-prod")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> productService.getProduct("missing-prod"))
                .isInstanceOf(ProductNotFoundException.class)
                .hasMessage("Product not found with id: missing-prod");

        verify(productCacheService, never()).put(any(), any());
    }
}
