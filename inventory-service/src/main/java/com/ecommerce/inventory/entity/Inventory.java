package com.ecommerce.inventory.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "inventory")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Inventory {
    
    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID id;
    
    @ManyToOne
    @JoinColumn(name = "product_id", nullable = false)
    private Product product;
    
    @Column(name = "warehouse_location")
    private String warehouseLocation;
    
    @Column(name = "available_quantity", nullable = false)
    @Builder.Default
    private int availableQuantity = 0;
    
    @Column(name = "reserved_quantity", nullable = false)
    @Builder.Default
    private int reservedQuantity = 0;
    
    @Column(name = "total_quantity", nullable = false)
    @Builder.Default
    private int totalQuantity = 0;
    
    @Column(name = "reorder_level")
    @Builder.Default
    private int reorderLevel = 10;
    
    @UpdateTimestamp
    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}