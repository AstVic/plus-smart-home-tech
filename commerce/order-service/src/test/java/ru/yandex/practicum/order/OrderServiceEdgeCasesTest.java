package ru.yandex.practicum.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class OrderServiceEdgeCasesTest {

    @Autowired
    private MockMvc mvc;
    @Autowired
    private ObjectMapper json;

    @Test
    void storedOrderContainsIndependentProductSnapshot() throws Exception {
        String order = mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName":"Edge Buyer","customerEmail":"edge-buyer@example.com",
                                 "items":[{"productId":999999,"productName":"Snapshot","quantity":3,"price":0.11}]}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CREATED"))
                .andExpect(jsonPath("$.createdAt").exists())
                .andExpect(jsonPath("$.totalPrice").value(0.33))
                .andReturn().getResponse().getContentAsString();
        int orderId = json.readTree(order).get("id").asInt();

        mvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").isNumber())
                .andExpect(jsonPath("$.items[0].productId").value(999999))
                .andExpect(jsonPath("$.items[0].productName").value("Snapshot"))
                .andExpect(jsonPath("$.items[0].price").value(0.11))
                .andExpect(jsonPath("$.totalPrice").value(0.33));
        mvc.perform(get("/api/orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", hasItem(orderId)));
        mvc.perform(get("/api/orders/by-email").param("email", "EDGE-BUYER@example.com"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", hasItem(orderId)));
    }

    @Test
    void nullOrderItemAndMissingOrderReturnClientErrors() throws Exception {
        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName":"Buyer","customerEmail":"buyer@example.com","items":[null]}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.validationErrors").exists());
        mvc.perform(get("/api/orders/{id}", Long.MAX_VALUE))
                .andExpect(status().isNotFound());
        mvc.perform(get("/api/orders/by-email"))
                .andExpect(status().isBadRequest());
    }
}
