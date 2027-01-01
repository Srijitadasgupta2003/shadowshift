package com.shadowshift.v1.controller;

import com.shadowshift.v1.consumer.V1OrderEventConsumer;
import com.shadowshift.v1.consumer.V1OrderEventConsumer.V1Status;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/v1")
public class V1StatusController {

    private final V1OrderEventConsumer consumer;

    public V1StatusController(V1OrderEventConsumer consumer) {
        this.consumer = consumer;
    }

    @GetMapping("/status")
    public V1Status status() {
        return consumer.getStatus();
    }
}