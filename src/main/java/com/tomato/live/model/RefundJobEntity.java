package com.tomato.live.model;

import jakarta.persistence.*;

import java.math.BigDecimal;

@Entity
@Table(name = "refund_jobs", indexes = {
        @Index(name = "idx_refund_jobs_status", columnList = "status,created_at_epoch_ms"),
        @Index(name = "idx_refund_jobs_claim", columnList = "status,next_attempt_at_epoch_ms")
})
public class RefundJobEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_id", nullable = false, unique = true, length = 64)
    private String orderId;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 24)
    private String status; // PENDING, PROCESSING, DONE, DEAD_LETTER

    @Column(nullable = false, length = 500)
    private String reason;

    @Column(nullable = false)
    private int attempts = 0;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts = 5;

    @Column(name = "next_attempt_at_epoch_ms", nullable = false)
    private long nextAttemptAtEpochMs = 0L;

    @Column(name = "locked_by", length = 100)
    private String lockedBy;

    @Column(name = "locked_at_epoch_ms")
    private Long lockedAtEpochMs;

    @Column(name = "last_error", length = 500)
    private String lastError;

    @Column(name = "gateway_refund_id", length = 120)
    private String gatewayRefundId;

    @Column(name = "created_at_epoch_ms", nullable = false)
    private long createdAtEpochMs;

    @Column(name = "updated_at_epoch_ms", nullable = false)
    private long updatedAtEpochMs;

    public Long getId() { return id; }
    public int getAttempts() { return attempts; }
    public void setAttempts(int attempts) { this.attempts = attempts; }
    public int getMaxAttempts() { return maxAttempts; }
    public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }
    public long getNextAttemptAtEpochMs() { return nextAttemptAtEpochMs; }
    public void setNextAttemptAtEpochMs(long nextAttemptAtEpochMs) { this.nextAttemptAtEpochMs = nextAttemptAtEpochMs; }
    public String getLockedBy() { return lockedBy; }
    public void setLockedBy(String lockedBy) { this.lockedBy = lockedBy; }
    public Long getLockedAtEpochMs() { return lockedAtEpochMs; }
    public void setLockedAtEpochMs(Long lockedAtEpochMs) { this.lockedAtEpochMs = lockedAtEpochMs; }
    public String getLastError() { return lastError; }
    public void setLastError(String lastError) { this.lastError = lastError; }
    public String getGatewayRefundId() { return gatewayRefundId; }
    public void setGatewayRefundId(String gatewayRefundId) { this.gatewayRefundId = gatewayRefundId; }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getReason() { return reason; }
    public void setReason(String reason) { this.reason = reason; }
    public long getCreatedAtEpochMs() { return createdAtEpochMs; }
    public void setCreatedAtEpochMs(long createdAtEpochMs) { this.createdAtEpochMs = createdAtEpochMs; }
    public long getUpdatedAtEpochMs() { return updatedAtEpochMs; }
    public void setUpdatedAtEpochMs(long updatedAtEpochMs) { this.updatedAtEpochMs = updatedAtEpochMs; }
}
