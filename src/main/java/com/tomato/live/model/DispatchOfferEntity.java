package com.tomato.live.model;

import jakarta.persistence.*;

@Entity
@Table(name = "dispatch_offers", indexes = {
        @Index(name = "idx_offers_rider_status", columnList = "riderId,status"),
        @Index(name = "idx_offers_order_status", columnList = "orderId,status"),
        @Index(name = "idx_offers_expires", columnList = "status,expiresAtEpochMs")
})
public class DispatchOfferEntity {
    @Id
    private String id;

    @Column(nullable = false)
    private String orderId;

    @Column(nullable = false)
    private String riderId;

    /**
     * Database-enforced unique active-offer constraint across multiple app instances.
     * Set to `orderId` ONLY while status == PENDING; cleared to `null` on terminal offer states.
     */
    @Column(name = "active_order_key", unique = true)
    private String activeOrderKey;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OfferStatus status = OfferStatus.PENDING;

    private Double distanceKm;

    @Column(nullable = false)
    private double surgeMultiplier = 1.0;

    @Column(nullable = false)
    private long createdAtEpochMs;

    @Column(nullable = false)
    private long expiresAtEpochMs;

    private Long respondedAtEpochMs;

    @Version
    private Long version;

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getRiderId() { return riderId; }
    public void setRiderId(String riderId) { this.riderId = riderId; }
    public String getActiveOrderKey() { return activeOrderKey; }
    public void setActiveOrderKey(String activeOrderKey) { this.activeOrderKey = activeOrderKey; }
    public OfferStatus getStatus() { return status; }
    public void setStatus(OfferStatus status) { this.status = status; }
    public Double getDistanceKm() { return distanceKm; }
    public void setDistanceKm(Double distanceKm) { this.distanceKm = distanceKm; }
    public double getSurgeMultiplier() { return surgeMultiplier; }
    public void setSurgeMultiplier(double surgeMultiplier) { this.surgeMultiplier = surgeMultiplier; }
    public long getCreatedAtEpochMs() { return createdAtEpochMs; }
    public void setCreatedAtEpochMs(long createdAtEpochMs) { this.createdAtEpochMs = createdAtEpochMs; }
    public long getExpiresAtEpochMs() { return expiresAtEpochMs; }
    public void setExpiresAtEpochMs(long expiresAtEpochMs) { this.expiresAtEpochMs = expiresAtEpochMs; }
    public Long getRespondedAtEpochMs() { return respondedAtEpochMs; }
    public void setRespondedAtEpochMs(Long respondedAtEpochMs) { this.respondedAtEpochMs = respondedAtEpochMs; }
    public Long getVersion() { return version; }
}
