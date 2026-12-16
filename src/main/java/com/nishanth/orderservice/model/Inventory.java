package com.nishanth.orderservice.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import jakarta.validation.constraints.Min;

@Entity
@Table(name = "inventory")
public class Inventory {

    @Id
    @Column(nullable = false, updatable = false)
    private String id;

    @Min(value = 0, message = "Available quantity must be at least 0")
    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Version
    private Long version;

    public Inventory() {
    }

    public Inventory(String productId, int availableQuantity) {
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("Available quantity must be at least 0");
        }
        this.id = productId;
        this.availableQuantity = availableQuantity;
    }

    public String getId() {
        return id;
    }

    public int getAvailableQuantity() {
        return availableQuantity;
    }

    public void setAvailableQuantity(int availableQuantity) {
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("Available quantity must be at least 0");
        }
        this.availableQuantity = availableQuantity;
    }

    public Long getVersion() {
        return version;
    }
}
