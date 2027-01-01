package com.shadowshift.v2.controller;

import com.shadowshift.v2.consumer.V2OrderEventConsumer;
import com.shadowshift.v2.consumer.V2OrderEventConsumer.V2Status;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/v2")
public class V2StatusController {

    private final V2OrderEventConsumer consumer;

    public V2StatusController(V2OrderEventConsumer consumer) {
        this.consumer = consumer;
    }

    @GetMapping("/status")
    public V2Status status() {
        return consumer.getStatus();
    }
}