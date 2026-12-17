package com.nishanth.orderservice.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.nishanth.orderservice.dto.ProductResponse;
import com.nishanth.orderservice.exception.GlobalExceptionHandler;
import com.nishanth.orderservice.exception.ProductNotFoundException;
import com.nishanth.orderservice.service.ProductService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(ProductController.class)
@Import(GlobalExceptionHandler.class)
class ProductControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ProductService productService;

    @Test
    void getProduct_whenExists_returns200WithProductResponse() throws Exception {
        when(productService.getProduct("prod-123"))
                .thenReturn(new ProductResponse("prod-123", 15));

        mockMvc.perform(get("/api/products/{productId}", "prod-123"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value("prod-123"))
                .andExpect(jsonPath("$.availableQuantity").value(15));
    }

    @Test
    void getProduct_whenNotFound_returns404WithErrorResponse() throws Exception {
        when(productService.getProduct("prod-missing"))
                .thenThrow(new ProductNotFoundException("prod-missing"));

        mockMvc.perform(get("/api/products/{productId}", "prod-missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"))
                .andExpect(jsonPath("$.message").value("Product not found with id: prod-missing"))
                .andExpect(jsonPath("$.path").value("/api/products/prod-missing"));
    }
}
