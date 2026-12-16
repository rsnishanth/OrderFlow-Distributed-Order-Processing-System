package com.nishanth.orderservice.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.exception.GlobalExceptionHandler;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.service.OrderService;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(OrderController.class)
@Import(GlobalExceptionHandler.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private OrderService orderService;

    @Test
    void createOrder_returns201WithOrderResponse() throws Exception {
        UUID orderId = UUID.randomUUID();
        Instant now = Instant.now();
        OrderResponse response = new OrderResponse(orderId, "cust-123", "prod-456", 2, OrderStatus.PENDING, now);
        when(orderService.createOrder(any(CreateOrderRequest.class), eq("idem-key-1")))
                .thenReturn(new OrderService.CreateOrderResult(response, true));

        CreateOrderRequest request = new CreateOrderRequest("cust-123", "prod-456", 2);

        mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", "idem-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(orderId.toString()))
                .andExpect(jsonPath("$.customerId").value("cust-123"))
                .andExpect(jsonPath("$.productId").value("prod-456"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.createdAt").exists());
    }

    @Test
    void createOrder_withDuplicateKey_returns200WithExistingOrderResponse() throws Exception {
        UUID orderId = UUID.randomUUID();
        Instant now = Instant.now();
        OrderResponse response = new OrderResponse(orderId, "cust-123", "prod-456", 2, OrderStatus.PENDING, now);
        when(orderService.createOrder(any(CreateOrderRequest.class), eq("idem-key-dup")))
                .thenReturn(new OrderService.CreateOrderResult(response, false));

        CreateOrderRequest request = new CreateOrderRequest("cust-123", "prod-456", 2);

        mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", "idem-key-dup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(orderId.toString()))
                .andExpect(jsonPath("$.customerId").value("cust-123"))
                .andExpect(jsonPath("$.productId").value("prod-456"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void createOrder_withMissingIdempotencyKeyHeader_returns400WithJsonError() throws Exception {
        CreateOrderRequest request = new CreateOrderRequest("cust-123", "prod-456", 2);

        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"))
                .andExpect(jsonPath("$.message").value("Required header 'Idempotency-Key' is missing"))
                .andExpect(jsonPath("$.path").value("/api/orders"));

        verifyNoInteractions(orderService);
    }

    @Test
    void createOrder_withBlankIdempotencyKeyHeader_returns400WithJsonError() throws Exception {
        CreateOrderRequest request = new CreateOrderRequest("cust-123", "prod-456", 2);

        mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", "   ")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"))
                .andExpect(jsonPath("$.message").value("Idempotency-Key header must not be blank"))
                .andExpect(jsonPath("$.path").value("/api/orders"));

        verifyNoInteractions(orderService);
    }

    @Test
    void createOrder_withInvalidRequest_returns400WithFieldErrors() throws Exception {
        CreateOrderRequest invalidRequest = new CreateOrderRequest("", "   ", 0);

        mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", "idem-key-invalid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalidRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"))
                .andExpect(jsonPath("$.message").value("Validation failed"))
                .andExpect(jsonPath("$.path").value("/api/orders"))
                .andExpect(jsonPath("$.fieldErrors.customerId").value("Customer ID is required"))
                .andExpect(jsonPath("$.fieldErrors.productId").value("Product ID is required"))
                .andExpect(jsonPath("$.fieldErrors.quantity").value("Quantity must be at least 1"));
    }

    @Test
    void getOrderById_whenExists_returns200() throws Exception {
        UUID orderId = UUID.randomUUID();
        Instant now = Instant.now();
        OrderResponse response = new OrderResponse(orderId, "cust-123", "prod-456", 3, OrderStatus.PENDING, now);
        when(orderService.getOrderById(orderId)).thenReturn(response);

        mockMvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(orderId.toString()))
                .andExpect(jsonPath("$.customerId").value("cust-123"))
                .andExpect(jsonPath("$.productId").value("prod-456"))
                .andExpect(jsonPath("$.quantity").value(3))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void getOrderById_whenNotFound_returns404WithErrorResponse() throws Exception {
        UUID orderId = UUID.randomUUID();
        when(orderService.getOrderById(orderId)).thenThrow(new OrderNotFoundException(orderId));

        mockMvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"))
                .andExpect(jsonPath("$.message").value("Order not found with id: " + orderId))
                .andExpect(jsonPath("$.path").value("/api/orders/" + orderId));
    }
}
