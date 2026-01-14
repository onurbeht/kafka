package com.kafka.transaction.service;

import com.kafka.transaction.dtos.TransactionDto;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ConsumerService {

    @KafkaListener(topics = "transactions", containerFactory = "concurrentKafkaListenerContainerFactory")
    public void consumeTransaction(TransactionDto data) {
        System.out.println("Transaction Received: " + data);
    }

}
