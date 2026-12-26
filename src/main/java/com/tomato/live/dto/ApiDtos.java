package com.tomato.live.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

public final class ApiDtos {
    private ApiDtos() {}

    public record LatLng(
            @NotNull @DecimalMin("-90.0") @DecimalMax("90.0") Double lat,
            @NotNull @DecimalMin("-180.0") @DecimalMax("180.0") Double lng
    ) {}

    // ---- Auth ----
    public record RegisterRequest(
            @NotBlank @Email @Size(min = 3, max = 120) String email,
            @NotBlank @Size(min = 8, max = 72) String password,
            @NotBlank String role,
            String name,
            @Min(1) @Max(5) Integer capacity,
            @Valid LatLng location
    ) {}

    public record LoginRequest(
            @NotBlank @Email String email,
            @NotBlank String password
    ) {}

    public record TokenResponse(
            @JsonProperty("access_token") String accessToken,
            @JsonProperty("token_type") String tokenType,
            @JsonProperty("actor_id") String actorId,
            String role
    ) {}

    // ---- Orders ----
    public record OrderItemDto(
            @NotBlank @Size(max = 120) String name,
            @NotNull @Min(1) @Max(50) Integer quantity,
            @NotNull @DecimalMin(value = "0.01") @DecimalMax(value = "100000.00") @Digits(integer = 6, fraction = 2) BigDecimal price
    ) {}

    public record CreateOrderRequest(
            @NotBlank @JsonProperty("restaurant_id") String restaurantId,
            @NotEmpty @Size(max = 50) @Valid List<OrderItemDto> items,
            @Valid LatLng pickup,
            @Valid LatLng dropoff,
            @DecimalMin(value = "0.01") @DecimalMax(value = "500000.00") @Digits(integer = 6, fraction = 2) BigDecimal total,
            @Size(max = 300) String notes
    ) {}

    public record UpdateOrderStatusRequest(
            @NotBlank String status,
            @Size(max = 300) String reason
    ) {}

    public record OrderEventDto(
            @JsonProperty("from_status") String fromStatus,
            @JsonProperty("to_status") String toStatus,
            @JsonProperty("actor_id") String actorId,
            @JsonProperty("actor_role") String actorRole,
            String reason,
            @JsonProperty("created_at") double createdAt
    ) {}

    public record OrderResponse(
            String id,
            String status,
            double total,
            @JsonProperty("customer_id") String customerId,
            @JsonProperty("restaurant_id") String restaurantId,
            @JsonProperty("rider_id") String riderId,
            @JsonProperty("payment_status") String paymentStatus,
            List<Map<String, Object>> items,
            LatLng pickup,
            LatLng dropoff,
            @JsonProperty("eta_seconds") Integer etaSeconds,
            @JsonProperty("surge_multiplier") double surgeMultiplier,
            @JsonProperty("batch_id") String batchId,
            String notes,
            @JsonProperty("created_at") double createdAt,
            @JsonProperty("updated_at") double updatedAt,
            List<OrderEventDto> history
    ) {}

    // ---- Riders & Offers ----
    public record RiderLocationRequest(
            @NotNull @DecimalMin("-90.0") @DecimalMax("90.0") Double lat,
            @NotNull @DecimalMin("-180.0") @DecimalMax("180.0") Double lng,
            @DecimalMin("0.0") @DecimalMax("360.0") Double heading,
            @DecimalMin("0.0") @DecimalMax("150.0") Double speed_kmh,
            Double timestamp
    ) {}

    public record OfferItemDto(
            @JsonProperty("offer_id") String offerId,
            @JsonProperty("order_id") String orderId,
            String status,
            @JsonProperty("distance_km") Double distanceKm,
            @JsonProperty("expires_at") double expiresAt,
            @JsonProperty("surge_multiplier") double surgeMultiplier
    ) {}

    public record RiderOffersResponse(List<OfferItemDto> offers) {}

    // ---- Eval Hooks ----
    public record EvalActorsRequest(
            @Min(0) @Max(500) int riders,
            @Min(0) @Max(100) int restaurants,
            @Min(0) @Max(500) int customers,
            @NotNull @Valid LatLng near,
            @JsonProperty("rider_capacity") @Min(1) @Max(5) Integer riderCapacity
    ) {}

    public record EvalRiderDto(String id, String token, int capacity) {}
    public record EvalSimpleActorDto(String id, String token) {}
    public record EvalActorsResponse(
            List<EvalRiderDto> riders,
            List<EvalSimpleActorDto> restaurants,
            List<EvalSimpleActorDto> customers
    ) {}

    // ---- AI Support ----
    public record SupportAskRequest(
            @NotBlank @JsonProperty("order_id") String orderId,
            @NotBlank @Size(max = 500) String question
    ) {}

    public record SupportAskResponse(
            @JsonProperty("order_id") String orderId,
            String answer,
            @JsonProperty("order_status") String orderStatus,
            @JsonProperty("delay_classification") String delayClassification,
            @JsonProperty("delay_reason") String delayReason,
            @JsonProperty("eta_seconds") Integer etaSeconds,
            @JsonProperty("tool_calls") List<Map<String, Object>> toolCalls,
            boolean grounded
    ) {}
}
