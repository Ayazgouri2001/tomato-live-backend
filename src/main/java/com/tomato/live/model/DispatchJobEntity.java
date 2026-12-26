package com.tomato.live.model;

import jakarta.persistence.*;

@Entity
@Table(name = "dispatch_jobs", indexes = {
        @Index(name = "idx_dispatch_jobs_status", columnList = "status,created_at_epoch_ms"),
        @Index(name = "idx_dispatch_jobs_status_next", columnList = "status,next_attempt_at_epoch_ms,created_at_epoch_ms"),
        @Index(name = "idx_dispatch_jobs_order", columnList = "order_id")
})
public class DispatchJobEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_id", nullable = false, length = 64)
    private String orderId;

    /** Unique while PENDING/PROCESSING; NULL once DONE or DEAD_LETTER so DB prevents duplicate active jobs. */
    @Column(name = "active_order_key", unique = true, length = 64)
    private String activeOrderKey;

    @Column(nullable = false, length = 24)
    private String status; // PENDING, PROCESSING, DONE, DEAD_LETTER

    @Column(nullable = false)
    private int attempts = 0;

    @Column(name = "next_attempt_at_epoch_ms", nullable = false)
    private long nextAttemptAtEpochMs = 0L;

    @Column(name = "created_at_epoch_ms", nullable = false)
    private long createdAtEpochMs;

    @Column(name = "updated_at_epoch_ms", nullable = false)
    private long updatedAtEpochMs;

    public Long getId() { return id; }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getActiveOrderKey() { return activeOrderKey; }
    public void setActiveOrderKey(String activeOrderKey) { this.activeOrderKey = activeOrderKey; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public int getAttempts() { return attempts; }
    public void setAttempts(int attempts) { this.attempts = attempts; }
    public long getNextAttemptAtEpochMs() { return nextAttemptAtEpochMs; }
    public void setNextAttemptAtEpochMs(long nextAttemptAtEpochMs) { this.nextAttemptAtEpochMs = nextAttemptAtEpochMs; }
    public long getCreatedAtEpochMs() { return createdAtEpochMs; }
    public void setCreatedAtEpochMs(long createdAtEpochMs) { this.createdAtEpochMs = createdAtEpochMs; }
    public long getUpdatedAtEpochMs() { return updatedAtEpochMs; }
    public void setUpdatedAtEpochMs(long updatedAtEpochMs) { this.updatedAtEpochMs = updatedAtEpochMs; }
}
