package com.shadowshift.migrationController.model;

public enum MigrationJobStatus {
    RUNNING,
    COMPLETED,
    ROLLED_BACK,
    FAILED,
    PAUSED
}