package com.example.payment.messaging;

import com.example.payment.model.Payment;
import com.example.payment.repository.PaymentRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderEventListener {

    private final PaymentRepository paymentRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public OrderEventListener(PaymentRepository paymentRepository) {
        this.paymentRepository = paymentRepository;
    }

    @KafkaListener(topics = "order-topic", groupId = "payment-group")
    public void handleOrderEvent(String message) {
        try {
            JsonNode node = objectMapper.readTree(message);
            long orderId = node.has("orderId") ? node.get("orderId").asLong() : 0L;
            BigDecimal amount = node.has("amount") ? new BigDecimal(node.get("amount").asText()) : BigDecimal.ZERO;

            Payment p = new Payment();
            p.setOrderId(orderId);
            p.setAmount(amount);
            p.setStatus("PAID");
            paymentRepository.save(p);
            System.out.println("Payment created for orderId=" + orderId + " amount=" + amount);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
