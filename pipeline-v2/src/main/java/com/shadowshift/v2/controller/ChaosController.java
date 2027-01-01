package com.shadowshift.v2.controller;

import com.shadowshift.v2.chaos.ChaosConfig;
import com.shadowshift.v2.chaos.ChaosConfig.ChaosState;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/chaos")
public class ChaosController {

    private final ChaosConfig chaosConfig;

    public ChaosController(ChaosConfig chaosConfig) {
        this.chaosConfig = chaosConfig;
    }

    @GetMapping
    public ChaosState getState() {
        return chaosConfig.getState();
    }

    @PostMapping
    public ResponseEntity<ChaosState> updateChaos(@RequestBody ChaosUpdateRequest request) {
        ChaosState updated = chaosConfig.update(
                request.dropEventsRate(),
                request.doubleCountRate(),
                request.artificialDelayMs()
        );
        return ResponseEntity.ok(updated);
    }

    @PostMapping("/reset")
    public ChaosState resetChaos(
            @RequestParam(name = "clearCounters", defaultValue = "false") boolean clearCounters
    ) {
        return chaosConfig.reset(clearCounters);
    }

    public record ChaosUpdateRequest(
            Double dropEventsRate,
            Double doubleCountRate,
            Long artificialDelayMs
    ) {}
}