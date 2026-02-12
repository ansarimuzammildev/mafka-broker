
package com.mafka.mafka_broker.controller;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mafka.mafka_broker.service.TopicService;

@RestController
@RequestMapping("/topics")
public class TopicController {

    private final TopicService topicService;

    public TopicController(TopicService topicService) {
        this.topicService = topicService;
    }

    @PostMapping
    public String createTopic(
            @RequestParam String name,
            @RequestParam int partitions) {
        topicService.createTopic(name, partitions);
        return "Topic created";
    }
}