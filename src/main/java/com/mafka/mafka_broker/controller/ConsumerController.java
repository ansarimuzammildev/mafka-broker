package com.mafka.mafka_broker.controller;

import java.io.IOException;
import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mafka.mafka_broker.service.BrokerService;

@RestController
@RequestMapping("/consume")
public class ConsumerController {

    private final BrokerService brokerService;

    public ConsumerController(BrokerService brokerService) {
        this.brokerService = brokerService;
    }

    @GetMapping
    public List<String> consume(
            @RequestParam String topic,
            @RequestParam int partition,
            @RequestParam long offset) throws IOException {

        return brokerService.consume(topic, partition, offset);
    }
}

