package com.mafka.mafka_broker.controller;

import java.io.IOException;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.mafka.mafka_broker.modal.ProducerRequest;
import com.mafka.mafka_broker.service.BrokerService;

@RestController
@RequestMapping("/produce")
public class ProducerController {

    private final BrokerService brokerService;

    public ProducerController(BrokerService brokerService) {
        this.brokerService = brokerService;
    }

    @PostMapping
    public long produce(@RequestBody ProducerRequest request) throws IOException {
        return brokerService.produce(
                request.getTopic(),
                request.getKey(),
                request.getValue());
    }
}

