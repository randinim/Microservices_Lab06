package com.example.inventory.messaging;

import com.example.inventory.model.InventoryItem;
import com.example.inventory.repository.InventoryRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderEventListener {

    private final InventoryRepository inventoryRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public OrderEventListener(InventoryRepository inventoryRepository) {
        this.inventoryRepository = inventoryRepository;
    }

    @KafkaListener(topics = "order-topic", groupId = "inventory-group")
    public void handleOrderEvent(String message) {
        try {
            JsonNode node = objectMapper.readTree(message);
            String sku = node.has("sku") ? node.get("sku").asText() : null;
            int qty = node.has("quantity") ? node.get("quantity").asInt(1) : 1;
            if (sku != null) {
                Optional<InventoryItem> opt = inventoryRepository.findBySku(sku);
                if (opt.isPresent()) {
                    InventoryItem item = opt.get();
                    int newQty = Math.max(0, item.getQuantity() - qty);
                    item.setQuantity(newQty);
                    inventoryRepository.save(item);
                    System.out.println("Inventory updated for sku=" + sku + " newQty=" + newQty);
                } else {
                    System.out.println("No inventory item found for sku=" + sku);
                }
            } else {
                System.out.println("Order event contains no sku: " + message);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
