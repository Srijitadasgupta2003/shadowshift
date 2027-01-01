package com.shadowshift.migrationController.controller;

import com.shadowshift.migrationController.lag.KafkaLagMonitorService;
import com.shadowshift.migrationController.lag.LagSnapshot;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/lag")
public class LagController {

    private final KafkaLagMonitorService lagMonitorService;

    public LagController(KafkaLagMonitorService lagMonitorService) {
        this.lagMonitorService = lagMonitorService;
    }

    @GetMapping
    public LagSnapshot getLag() {
        return lagMonitorService.getLatestSnapshot();
    }
}