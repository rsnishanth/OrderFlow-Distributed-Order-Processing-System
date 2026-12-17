package com.nishanth.orderservice.service;

import com.nishanth.orderservice.dto.ProductResponse;
import com.nishanth.orderservice.exception.ProductNotFoundException;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.repository.InventoryRepository;
import org.springframework.stereotype.Service;

@Service
public class ProductService {

    private final InventoryRepository inventoryRepository;
    private final ProductCacheService productCacheService;

    public ProductService(
            InventoryRepository inventoryRepository,
            ProductCacheService productCacheService) {
        this.inventoryRepository = inventoryRepository;
        this.productCacheService = productCacheService;
    }

    public ProductResponse getProduct(String productId) {
        ProductCacheService.CacheLookup lookup = productCacheService.get(productId);
        if (lookup.isHit()) {
            return lookup.value();
        }

        Inventory inventory = inventoryRepository.findById(productId)
                .orElseThrow(() -> new ProductNotFoundException(productId));

        ProductResponse response = ProductResponse.from(inventory);
        if (lookup.isMiss()) {
            productCacheService.put(productId, response);
        }
        return response;
    }
}
