package com.example.order.controller;

import com.example.order.model.Order;
import com.example.order.repository.OrderRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public OrderController(OrderRepository orderRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping
    public List<Order> list() {
        return orderRepository.findAll();
    }

    @PostMapping
    public Order create(@RequestBody Order order) {
        Order saved = orderRepository.save(order);
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("orderId", saved.getId());
            event.put("amount", saved.getTotalAmount());
            event.put("sku", "DEFAULT-SKU");
            event.put("quantity", 1);
            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("order-topic", payload);
        } catch (Exception e) {
            // log and continue
            e.printStackTrace();
        }
        return saved;
    }
}
