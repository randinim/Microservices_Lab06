package com.example.inventory.repository;

import com.example.inventory.model.InventoryItem;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface InventoryRepository extends JpaRepository<InventoryItem, Long> {
	Optional<InventoryItem> findBySku(String sku);
}
