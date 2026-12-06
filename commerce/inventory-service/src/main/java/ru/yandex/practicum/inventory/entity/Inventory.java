package ru.yandex.practicum.inventory.entity;

import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;

@Entity
@Table(name = "inventory")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Inventory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private Long productId;

    @Column(nullable = false)
    private int quantity;

    @Column(nullable = false)
    private int reservedQuantity;

    @Version
    private Long version;

    public Inventory(Long productId, int quantity) {
        this.productId = productId;
        this.quantity = quantity;
    }

    public int getAvailableQuantity() {
        return quantity - reservedQuantity;
    }

    public void updateQuantity(int quantity) {
        if (quantity < reservedQuantity) {
            throw new IllegalArgumentException("Общее количество не может быть меньше зарезервированного");
        }
        this.quantity = quantity;
    }

    public void reserve(int quantity) {
        if (quantity > getAvailableQuantity()) {
            throw new InsufficientStockException("Недостаточно товара " + productId
                    + ": запрошено " + quantity + ", доступно " + getAvailableQuantity());
        }
        reservedQuantity += quantity;
    }
}
