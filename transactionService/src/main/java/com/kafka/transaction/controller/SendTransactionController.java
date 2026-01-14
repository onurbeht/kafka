package com.kafka.transaction.controller;

import com.kafka.transaction.dtos.TransactionDto;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("compra")
public class SendTransactionController {

    private final KafkaTemplate<String, TransactionDto> kafkaTemplate;

    public SendTransactionController(KafkaTemplate<String, TransactionDto> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public ResponseEntity<String> processarCompra(@RequestBody TransactionDto data) {
        System.out.println("Transaction received controller: " +  data);
        kafkaTemplate.send("transactions", data.idUser(), data)
                .whenComplete((res, ex) -> {
                    if(ex != null) {
                        System.out.println(ex.getMessage());
                    } else {
                        System.out.println(res.toString());
                    }
                });

        return ResponseEntity.ok("Transferência realizada com sucesso");
    }

}
