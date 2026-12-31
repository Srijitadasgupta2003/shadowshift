package com.shadowshift.common.migration;

public enum MigrationStage {

    SHADOW,
    REVERSE_SHADOW,
    CLEANUP;

    public boolean canPromoteTo(MigrationStage next) {
        return (this == SHADOW && next == REVERSE_SHADOW)
                || (this == REVERSE_SHADOW && next == CLEANUP);
    }

    public boolean canRollbackTo(MigrationStage target) {
        return this == REVERSE_SHADOW && target == SHADOW;
    }
}