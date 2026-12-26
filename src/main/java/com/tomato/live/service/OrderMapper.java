package com.tomato.live.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.dto.ApiDtos.LatLng;
import com.tomato.live.dto.ApiDtos.OrderEventDto;
import com.tomato.live.dto.ApiDtos.OrderResponse;
import com.tomato.live.model.OrderEntity;
import com.tomato.live.repo.OrderEventRepository;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
public class OrderMapper {
    private final ObjectMapper mapper;
    private final OrderEventRepository eventRepo;

    public OrderMapper(ObjectMapper mapper, OrderEventRepository eventRepo) {
        this.mapper = mapper;
        this.eventRepo = eventRepo;
    }

    public OrderResponse toResponse(OrderEntity o) {
        return toResponse(o, false);
    }

    public OrderResponse toResponse(OrderEntity o, boolean includeHistory) {
        List<Map<String, Object>> items;
        try {
            items = mapper.readValue(o.getItemsJson(), new TypeReference<>() {});
        } catch (Exception e) {
            items = List.of();
        }
        LatLng pickup = (o.getPickupLat() != null && o.getPickupLng() != null)
                ? new LatLng(o.getPickupLat(), o.getPickupLng()) : null;
        LatLng dropoff = (o.getDropoffLat() != null && o.getDropoffLng() != null)
                ? new LatLng(o.getDropoffLat(), o.getDropoffLng()) : null;

        List<OrderEventDto> history = includeHistory
                ? eventRepo.findTop100ByOrderIdAndIdGreaterThanOrderByIdAsc(o.getId(), 0L).stream()
                        .map(e -> new OrderEventDto(
                                e.getFromStatus(), e.getToStatus(), e.getActorId(),
                                e.getActorRole(), e.getReason(), e.getCreatedAtEpochMs() / 1000.0))
                        .toList()
                : List.of();

        return new OrderResponse(
                o.getId(),
                o.getStatus().name(),
                o.getTotal(),
                o.getCustomerId(),
                o.getRestaurantId(),
                o.getRiderId(),
                o.getPaymentStatus().name(),
                items,
                pickup,
                dropoff,
                o.getEtaSeconds(),
                o.getSurgeMultiplier(),
                o.getBatchId(),
                o.getNotes(),
                o.getCreatedAtEpochMs() / 1000.0,
                o.getUpdatedAtEpochMs() / 1000.0,
                history
        );
    }
}
