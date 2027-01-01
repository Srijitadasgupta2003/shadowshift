package com.shadowshift.migrationController.controller;

import com.shadowshift.migrationController.parity.ParityAuditRecord;
import com.shadowshift.migrationController.parity.RollingParityValidatorService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/parity")
public class ParityController {

    private final RollingParityValidatorService validatorService;

    public ParityController(RollingParityValidatorService validatorService) {
        this.validatorService = validatorService;
    }

    @GetMapping("/latest")
    public ResponseEntity<ParityAuditRecord> getLatest() {
        return validatorService.getLatestRecord()
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @GetMapping("/history")
    public List<ParityAuditRecord> getHistory(
            @RequestParam(name = "limit", defaultValue = "20") int limit
    ) {
        return validatorService.getHistory(limit);
    }

    @PostMapping("/check")
    public ParityAuditRecord triggerCheckNow() {
        return validatorService.runParityCheck();
    }
}