package com.shadowshift.migrationController.reconciler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

@Component
public class PostgresAdvisoryLeaderLock {

    private static final Logger log = LoggerFactory.getLogger(PostgresAdvisoryLeaderLock.class);

    private static final String TRY_LOCK_SQL = "SELECT pg_try_advisory_lock(hashtext(?)::bigint)";
    private static final String UNLOCK_SQL = "SELECT pg_advisory_unlock(hashtext(?)::bigint)";

    private final DataSource dataSource;

    public PostgresAdvisoryLeaderLock(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public boolean executeWithLock(String lockName, Runnable work) {
        try (Connection conn = dataSource.getConnection()) {
            if (!tryAcquire(conn, lockName)) {
                log.debug("[Leader Lock] Lock '{}' held by another reconciler instance; skipping tick", lockName);
                return false;
            }
            try {
                work.run();
                return true;
            } finally {
                releaseQuietly(conn, lockName);
            }
        } catch (SQLException ex) {
            log.error("[Leader Lock] Failed acquiring PostgreSQL advisory lock '{}': {}", lockName, ex.getMessage(), ex);
            return false;
        }
    }

    private boolean tryAcquire(Connection conn, String lockName) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(TRY_LOCK_SQL)) {
            ps.setString(1, lockName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private void releaseQuietly(Connection conn, String lockName) {
        try (PreparedStatement ps = conn.prepareStatement(UNLOCK_SQL)) {
            ps.setString(1, lockName);
            ps.executeQuery().close();
        } catch (SQLException ex) {
            log.warn("[Leader Lock] Error releasing advisory lock '{}': {}", lockName, ex.getMessage());
        }
    }
}