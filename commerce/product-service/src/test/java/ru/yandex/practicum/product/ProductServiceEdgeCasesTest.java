package ru.yandex.practicum.product;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class ProductServiceEdgeCasesTest {

    @Autowired
    private MockMvc mvc;
    @Autowired
    private ObjectMapper json;

    @Test
    void deactivatedProductIsHiddenFromCatalogButRemainsAvailableById() throws Exception {
        String category = mvc.perform(post("/api/categories")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Edge category"}
                                """))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        long categoryId = json.readTree(category).get("id").asLong();
        String product = mvc.perform(post("/api/products")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Edge sensor","description":"Original description",
                                 "price":12.50,"categoryId":%d,"imageUrl":"https://example.com/sensor.png"}
                                """.formatted(categoryId)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.active").value(true))
                .andReturn().getResponse().getContentAsString();
        int productId = json.readTree(product).get("id").asInt();

        mvc.perform(get("/api/categories"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].name", hasItem("Edge category")));
        mvc.perform(get("/api/products/category/{id}", categoryId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", hasItem(productId)));
        mvc.perform(get("/api/products/search").param("query", "EDGE SENSOR"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", hasItem(productId)));

        mvc.perform(patch("/api/products/{id}", productId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"active":false,"description":null,"categoryId":null,"price":null}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.active").value(false))
                .andExpect(jsonPath("$.description").value("Original description"))
                .andExpect(jsonPath("$.price").value(12.50))
                .andExpect(jsonPath("$.category.id").value(categoryId));

        mvc.perform(get("/api/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", not(hasItem(productId))));
        mvc.perform(get("/api/products/category/{id}", categoryId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", not(hasItem(productId))));
        mvc.perform(get("/api/products/search").param("query", "Edge sensor"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", not(hasItem(productId))));
        mvc.perform(get("/api/products/{id}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.active").value(false));
    }

    @Test
    void missingResourcesAndMalformedRequestsReturnClientErrors() throws Exception {
        mvc.perform(get("/api/categories/{id}", Long.MAX_VALUE))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").exists());
        mvc.perform(get("/api/products/{id}", Long.MAX_VALUE))
                .andExpect(status().isNotFound());
        mvc.perform(post("/api/products").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Missing category","price":100,"categoryId":9223372036854775807}
                                """))
                .andExpect(status().isNotFound());
        mvc.perform(get("/api/products/search"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/products").contentType(MediaType.APPLICATION_JSON).content("{"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }
}
