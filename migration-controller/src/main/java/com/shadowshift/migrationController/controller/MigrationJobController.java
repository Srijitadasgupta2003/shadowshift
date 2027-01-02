package com.shadowshift.migrationController.controller;

import com.shadowshift.common.migration.MigrationStage;
import com.shadowshift.migrationController.model.MigrationJob;
import com.shadowshift.migrationController.reconciler.MigrationReconcilerService;
import com.shadowshift.migrationController.reconciler.MigrationReconcilerService.JobNotFoundException;
import com.shadowshift.migrationController.spi.RollbackAndRepairer.RollbackReport;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/migrations")
public class MigrationJobController {

    private final MigrationReconcilerService reconcilerService;

    public MigrationJobController(MigrationReconcilerService reconcilerService) {
        this.reconcilerService = reconcilerService;
    }

    @PostMapping
    public ResponseEntity<MigrationJob> createMigration(
            @RequestBody(required = false) CreateMigrationRequest request
    ) {
        String jobId = request != null ? request.jobId() : null;
        MigrationStage desired = (request != null && request.desiredStage() != null)
                ? request.desiredStage()
                : MigrationStage.CLEANUP;
        long requiredStreak = (request != null && request.requiredStreakSeconds() != null)
                ? request.requiredStreakSeconds()
                : 15L;

        MigrationJob created = reconcilerService.createJob(jobId, desired, requiredStreak);
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    @GetMapping
    public List<MigrationJob> listMigrations() {
        return reconcilerService.listJobs();
    }

    @GetMapping("/{jobId}")
    public MigrationJob getMigration(@PathVariable String jobId) {
        return reconcilerService.getJob(jobId);
    }

    @PatchMapping("/{jobId}/desired-stage")
    public MigrationJob updateDesiredStage(
            @PathVariable String jobId,
            @RequestBody UpdateDesiredStageRequest request
    ) {
        if (request == null || request.desiredStage() == null) {
            throw new IllegalArgumentException("desiredStage is required");
        }
        return reconcilerService.updateDesiredStage(jobId, request.desiredStage());
    }

    @PostMapping("/{jobId}/pause")
    public MigrationJob pauseMigration(@PathVariable String jobId) {
        return reconcilerService.pauseJob(jobId);
    }

    @PostMapping("/{jobId}/resume")
    public MigrationJob resumeMigration(@PathVariable String jobId) {
        return reconcilerService.resumeJob(jobId);
    }

    @PostMapping("/{jobId}/rollback")
    public RollbackReport manualRollback(
            @PathVariable String jobId,
            @RequestBody(required = false) ManualRollbackRequest request
    ) {
        String reason = request != null ? request.reason() : null;
        return reconcilerService.triggerManualRollback(jobId, reason);
    }

    @PostMapping("/reconcile")
    public Map<String, Object> triggerReconcileNow() {
        boolean acquired = reconcilerService.reconcileOnce();
        return Map.of(
                "lockAcquired", acquired,
                "executedAt", Instant.now()
        );
    }

    @ExceptionHandler(JobNotFoundException.class)
    public ResponseEntity<ApiError> handleNotFound(JobNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(new ApiError(404, "NOT_FOUND", ex.getMessage(), Instant.now()));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<ApiError> handleConflict(IllegalStateException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ApiError(409, "CONFLICT", ex.getMessage(), Instant.now()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiError> handleBadRequest(IllegalArgumentException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ApiError(400, "BAD_REQUEST", ex.getMessage(), Instant.now()));
    }

    public record CreateMigrationRequest(
            String jobId,
            MigrationStage desiredStage,
            Long requiredStreakSeconds
    ) {}

    public record UpdateDesiredStageRequest(MigrationStage desiredStage) {}

    public record ManualRollbackRequest(String reason) {}

    public record ApiError(int status, String error, String message, Instant timestamp) {}
}