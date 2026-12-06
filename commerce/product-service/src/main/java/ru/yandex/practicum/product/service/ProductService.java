package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.CreateProductRequest;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.dto.UpdateProductRequest;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.entity.Product;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.ProductMapper;
import ru.yandex.practicum.product.repository.ProductRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class ProductService {

    private final ProductRepository productRepository;
    private final CategoryService categoryService;

    public List<ProductDto> findAll() {
        return productRepository.findAllByActiveTrue().stream().map(ProductMapper::toDto).toList();
    }

    public ProductDto findById(Long id) {
        return ProductMapper.toDto(getProduct(id));
    }

    public List<ProductDto> findByCategory(Long categoryId) {
        categoryService.getCategory(categoryId);
        return productRepository.findAllByCategoryIdAndActiveTrue(categoryId)
                .stream().map(ProductMapper::toDto).toList();
    }

    public List<ProductDto> search(String query) {
        return productRepository.findAllByNameContainingIgnoreCaseAndActiveTrue(query)
                .stream().map(ProductMapper::toDto).toList();
    }

    @Transactional
    public ProductDto create(CreateProductRequest request) {
        Category category = request.categoryId() == null ? null : categoryService.getCategory(request.categoryId());
        Product product = new Product(request.name(), request.description(), request.price(), category, request.imageUrl());
        return ProductMapper.toDto(productRepository.save(product));
    }

    @Transactional
    public ProductDto update(Long id, UpdateProductRequest request) {
        Product product = getProduct(id);
        if (request.name() != null) {
            if (request.name().isBlank()) {
                throw new IllegalArgumentException("Название товара не может быть пустым");
            }
            product.setName(request.name());
        }
        if (request.description() != null) {
            product.setDescription(request.description());
        }
        if (request.price() != null) {
            product.setPrice(request.price());
        }
        if (request.categoryId() != null) {
            product.setCategory(categoryService.getCategory(request.categoryId()));
        }
        if (request.imageUrl() != null) {
            product.setImageUrl(request.imageUrl());
        }
        if (request.active() != null) {
            product.setActive(request.active());
        }
        return ProductMapper.toDto(product);
    }

    private Product getProduct(Long id) {
        return productRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Товар не найден: " + id));
    }
}
