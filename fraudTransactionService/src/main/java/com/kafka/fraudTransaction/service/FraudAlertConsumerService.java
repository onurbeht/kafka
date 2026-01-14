package com.kafka.fraudTransaction.service;

import com.kafka.fraudTransaction.dtos.TransactionDto;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class FraudAlertConsumerService {

    @KafkaListener(topics = "fraud-alert", containerFactory = "kafkaListenerContainerFactory")
    public void fraudListener(TransactionDto transactionDto) {
        System.out.println("Alerta de Fraude: " + transactionDto);
    }

}
