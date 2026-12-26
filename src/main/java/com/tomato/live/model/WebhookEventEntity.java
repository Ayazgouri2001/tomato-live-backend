package com.tomato.live.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;

@Entity
@Table(name = "webhook_events")
public class WebhookEventEntity {
    @Id
    private String eventId;

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false)
    private String orderId;

    @Column(name = "payload_hash", length = 128)
    private String payloadHash;

    @Lob
    @Column(nullable = false)
    private String payloadJson;

    @Column(nullable = false)
    private long processedAtEpochMs;

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getPayloadHash() { return payloadHash; }
    public void setPayloadHash(String payloadHash) { this.payloadHash = payloadHash; }
    public String getPayloadJson() { return payloadJson; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    public long getProcessedAtEpochMs() { return processedAtEpochMs; }
    public void setProcessedAtEpochMs(long processedAtEpochMs) { this.processedAtEpochMs = processedAtEpochMs; }
}
