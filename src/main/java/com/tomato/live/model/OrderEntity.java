package com.tomato.live.model;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Entity
@Table(name = "orders", indexes = {
        @Index(name = "idx_orders_status", columnList = "status"),
        @Index(name = "idx_orders_rider", columnList = "riderId"),
        @Index(name = "idx_orders_customer", columnList = "customerId"),
        @Index(name = "idx_orders_status_rider", columnList = "status,riderId")
})
public class OrderEntity {
    @Id
    private String id;

    @Column(nullable = false)
    private String customerId;

    @Column(nullable = false)
    private String restaurantId;

    private String riderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status = OrderStatus.PLACED;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus paymentStatus = PaymentStatus.PENDING;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal total = BigDecimal.ZERO;

    @Lob
    @Column(nullable = false)
    private String itemsJson;

    private Double pickupLat;
    private Double pickupLng;
    private Double dropoffLat;
    private Double dropoffLng;

    private Integer etaSeconds;

    @Column(nullable = false)
    private double surgeMultiplier = 1.0;

    private String batchId;
    private String notes;

    @Column(nullable = false)
    private long createdAtEpochMs;

    @Column(nullable = false)
    private long updatedAtEpochMs;

    /** Tracks last status/lifecycle transition separately from rider GPS pings so GPS never resets kitchen/dispatch delay timers. */
    @Column(name = "status_updated_at_epoch_ms", nullable = false)
    private long statusUpdatedAtEpochMs;

    @Column(name = "location_updated_at_epoch_ms")
    private Long locationUpdatedAtEpochMs;

    @Version
    private Long version;

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }
    public String getRestaurantId() { return restaurantId; }
    public void setRestaurantId(String restaurantId) { this.restaurantId = restaurantId; }
    public String getRiderId() { return riderId; }
    public void setRiderId(String riderId) { this.riderId = riderId; }
    public OrderStatus getStatus() { return status; }
    public void setStatus(OrderStatus status) { this.status = status; }
    public PaymentStatus getPaymentStatus() { return paymentStatus; }
    public void setPaymentStatus(PaymentStatus paymentStatus) { this.paymentStatus = paymentStatus; }

    public BigDecimal getTotalDecimal() {
        return total != null ? total : BigDecimal.ZERO;
    }

    public void setTotalDecimal(BigDecimal total) {
        this.total = total != null ? total.setScale(2, RoundingMode.HALF_UP) : BigDecimal.ZERO;
    }

    public double getTotal() {
        return getTotalDecimal().doubleValue();
    }

    public void setTotal(double total) {
        if (!Double.isFinite(total)) {
            throw new IllegalArgumentException("Order total must be finite");
        }
        this.total = BigDecimal.valueOf(total).setScale(2, RoundingMode.HALF_UP);
    }

    public String getItemsJson() { return itemsJson; }
    public void setItemsJson(String itemsJson) { this.itemsJson = itemsJson; }
    public Double getPickupLat() { return pickupLat; }
    public void setPickupLat(Double pickupLat) { this.pickupLat = pickupLat; }
    public Double getPickupLng() { return pickupLng; }
    public void setPickupLng(Double pickupLng) { this.pickupLng = pickupLng; }
    public Double getDropoffLat() { return dropoffLat; }
    public void setDropoffLat(Double dropoffLat) { this.dropoffLat = dropoffLat; }
    public Double getDropoffLng() { return dropoffLng; }
    public void setDropoffLng(Double dropoffLng) { this.dropoffLng = dropoffLng; }
    public Integer getEtaSeconds() { return etaSeconds; }
    public void setEtaSeconds(Integer etaSeconds) { this.etaSeconds = etaSeconds; }
    public double getSurgeMultiplier() { return surgeMultiplier; }
    public void setSurgeMultiplier(double surgeMultiplier) { this.surgeMultiplier = surgeMultiplier; }
    public String getBatchId() { return batchId; }
    public void setBatchId(String batchId) { this.batchId = batchId; }
    public String getNotes() { return notes; }
    public void setNotes(String notes) { this.notes = notes; }
    public long getCreatedAtEpochMs() { return createdAtEpochMs; }
    public void setCreatedAtEpochMs(long createdAtEpochMs) { this.createdAtEpochMs = createdAtEpochMs; }
    public long getUpdatedAtEpochMs() { return updatedAtEpochMs; }
    public void setUpdatedAtEpochMs(long updatedAtEpochMs) { this.updatedAtEpochMs = updatedAtEpochMs; }
    public long getStatusUpdatedAtEpochMs() { return statusUpdatedAtEpochMs > 0 ? statusUpdatedAtEpochMs : updatedAtEpochMs; }
    public void setStatusUpdatedAtEpochMs(long statusUpdatedAtEpochMs) { this.statusUpdatedAtEpochMs = statusUpdatedAtEpochMs; }
    public Long getLocationUpdatedAtEpochMs() { return locationUpdatedAtEpochMs; }
    public void setLocationUpdatedAtEpochMs(Long locationUpdatedAtEpochMs) { this.locationUpdatedAtEpochMs = locationUpdatedAtEpochMs; }
    public Long getVersion() { return version; }
}
