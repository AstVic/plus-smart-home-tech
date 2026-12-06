package ru.yandex.practicum.inventory;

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
class InventoryServiceEdgeCasesTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void stockCannotBeReducedBelowReservedQuantityOrCreatedTwice() throws Exception {
        int productId = 100_010;
        String body = "{\"productId\":" + productId + ",\"quantity\":5}";
        mvc.perform(post("/api/inventory").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/inventory").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest());

        mvc.perform(post("/api/inventory/reserve").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productId\":" + productId + ",\"quantity\":4}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.availableQuantity").value(1));
        mvc.perform(put("/api/inventory").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productId\":" + productId + ",\"quantity\":3}"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/inventory/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.quantity").value(5))
                .andExpect(jsonPath("$.reservedQuantity").value(4))
                .andExpect(jsonPath("$.availableQuantity").value(1));
        mvc.perform(get("/api/inventory"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].productId", hasItem(productId)));
        mvc.perform(get("/api/inventory/{productId}", Long.MAX_VALUE))
                .andExpect(status().isNotFound());
    }
}
