package com.shadowshift.producer.controller;

import com.shadowshift.producer.service.OrderEventGeneratorService;
import com.shadowshift.producer.service.OrderEventGeneratorService.ProducerStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/producer")
public class ProducerControlController {

    private final OrderEventGeneratorService generatorService;

    public ProducerControlController(OrderEventGeneratorService generatorService) {
        this.generatorService = generatorService;
    }

    @GetMapping("/status")
    public ProducerStatus status() {
        return generatorService.getStatus();
    }

    @PostMapping("/rate")
    public ResponseEntity<ProducerStatus> updateRate(@RequestParam int eventsPerSec) {
        generatorService.setRate(eventsPerSec);
        return ResponseEntity.ok(generatorService.getStatus());
    }

    @PostMapping("/pause")
    public ProducerStatus pause() {
        generatorService.pause();
        return generatorService.getStatus();
    }

    @PostMapping("/resume")
    public ProducerStatus resume() {
        generatorService.resume();
        return generatorService.getStatus();
    }
}
