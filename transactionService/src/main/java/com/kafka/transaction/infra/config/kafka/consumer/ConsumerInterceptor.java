package com.kafka.transaction.infra.config.kafka.consumer;

import com.kafka.transaction.dtos.TransactionDto;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;

@Component
public class ConsumerInterceptor implements RecordInterceptor<String, TransactionDto> {

    private final KafkaTemplate<String, TransactionDto> kafkaTemplate;

    public ConsumerInterceptor(KafkaTemplate<String, TransactionDto> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public ConsumerRecord<String, TransactionDto> intercept(ConsumerRecord<String, TransactionDto> record, Consumer<String, TransactionDto> consumer) {

        if(record.value().amount() == null || record.value().amount() == 0) {
            System.out.println("MSG descartada por estar null/vazio/0");
            return null;
        }
        if(record.value().amount() > 500) {
            System.out.println("MSG indo para fila fraud-alert...");
            kafkaTemplate.send("fraud-alert", record.value().idUser(), record.value());
        }

        return record;
    }
}
