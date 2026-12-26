package com.tomato.live.service;

import com.tomato.live.core.ApiException;
import com.tomato.live.model.OrderStatus;
import com.tomato.live.model.PaymentStatus;
import com.tomato.live.model.Role;
import org.springframework.http.HttpStatus;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * M2: Order state machine enforcing legal transitions, payment gating, and cancellation rules.
 */
public final class OrderStateMachine {
    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED = new EnumMap<>(OrderStatus.class);
    public static final Set<OrderStatus> TERMINAL = EnumSet.of(OrderStatus.DELIVERED, OrderStatus.CANCELLED);

    static {
        ALLOWED.put(OrderStatus.PLACED, EnumSet.of(OrderStatus.ACCEPTED, OrderStatus.CANCELLED));
        ALLOWED.put(OrderStatus.ACCEPTED, EnumSet.of(OrderStatus.READY, OrderStatus.CANCELLED));
        ALLOWED.put(OrderStatus.READY, EnumSet.of(OrderStatus.PICKED_UP, OrderStatus.CANCELLED));
        ALLOWED.put(OrderStatus.PICKED_UP, EnumSet.of(OrderStatus.DELIVERED));
        ALLOWED.put(OrderStatus.DELIVERED, EnumSet.noneOf(OrderStatus.class));
        ALLOWED.put(OrderStatus.CANCELLED, EnumSet.noneOf(OrderStatus.class));
    }

    private OrderStateMachine() {}

    public static void validate(OrderStatus current, OrderStatus target, PaymentStatus paymentStatus, Role actorRole) {
        if (current == target) {
            throw new ApiException("INVALID_TRANSITION",
                    "Order is already in status '" + current + "'", HttpStatus.CONFLICT);
        }
        Set<OrderStatus> allowed = ALLOWED.getOrDefault(current, EnumSet.noneOf(OrderStatus.class));
        if (!allowed.contains(target)) {
            throw new ApiException(
                    "INVALID_TRANSITION",
                    "Illegal status transition from '" + current + "' to '" + target + "'",
                    HttpStatus.CONFLICT,
                    Map.of("from", current.name(), "to", target.name(),
                            "allowed", allowed.stream().map(Enum::name).sorted().toList())
            );
        }
        if (target == OrderStatus.ACCEPTED && paymentStatus != PaymentStatus.SUCCEEDED) {
            throw new ApiException(
                    "PAYMENT_REQUIRED",
                    "Order cannot be accepted before payment succeeds",
                    HttpStatus.CONFLICT,
                    Map.of("payment_status", paymentStatus.name())
            );
        }
        if (actorRole != null && actorRole != Role.ADMIN) {
            if ((target == OrderStatus.ACCEPTED || target == OrderStatus.READY) && actorRole != Role.RESTAURANT) {
                throw new ApiException("FORBIDDEN",
                        "Only restaurant or admin can transition order to '" + target + "'", HttpStatus.FORBIDDEN);
            }
            if ((target == OrderStatus.PICKED_UP || target == OrderStatus.DELIVERED) && actorRole != Role.RIDER) {
                throw new ApiException("FORBIDDEN",
                        "Only rider or admin can transition order to '" + target + "'", HttpStatus.FORBIDDEN);
            }
            if (target == OrderStatus.CANCELLED && actorRole == Role.RIDER) {
                throw new ApiException("FORBIDDEN", "Riders cannot cancel customer orders", HttpStatus.FORBIDDEN);
            }
        }
    }
}
