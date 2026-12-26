package com.tomato.live.api;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ActorPrincipal;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.AuthFilter;
import com.tomato.live.dto.ApiDtos.OrderResponse;
import com.tomato.live.dto.ApiDtos.RiderLocationRequest;
import com.tomato.live.dto.ApiDtos.RiderOffersResponse;
import com.tomato.live.model.Role;
import com.tomato.live.service.DispatchWorker;
import com.tomato.live.service.OrderService;
import com.tomato.live.store.LocationStore;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/riders")
@Tag(name = "riders")
public class RiderController {
    private static final long MAX_FUTURE_SKEW_MS = 30_000L;
    private static final long MAX_STALE_PING_MS = 10 * 60_000L;

    private final LocationStore locationStore;
    private final OrderService orderService;
    private final DispatchWorker dispatchWorker;
    private final AppProperties props;

    public RiderController(LocationStore locationStore, OrderService orderService,
                           DispatchWorker dispatchWorker, AppProperties props) {
        this.locationStore = locationStore;
        this.orderService = orderService;
        this.dispatchWorker = dispatchWorker;
        this.props = props;
    }

    @PostMapping("/{riderId}/location")
    public Map<String, Object> updateLocation(
            @PathVariable String riderId,
            @Valid @RequestBody RiderLocationRequest req,
            HttpServletRequest httpReq
    ) {
        verifyRiderAccess(httpReq, riderId);

        if (Double.isNaN(req.lat()) || req.lat() < -90.0 || req.lat() > 90.0
                || Double.isNaN(req.lng()) || req.lng() < -180.0 || req.lng() > 180.0) {
            throw new ApiException("INVALID_COORDINATES",
                    "Latitude must be in [-90, 90] and longitude in [-180, 180]", HttpStatus.BAD_REQUEST);
        }

        long now = System.currentTimeMillis();
        long tsMs = req.timestamp() != null ? (long) (req.timestamp() * 1000.0) : now;
        if (tsMs > now + MAX_FUTURE_SKEW_MS) {
            throw new ApiException("INVALID_TIMESTAMP",
                    "Location timestamp cannot be in the future", HttpStatus.BAD_REQUEST);
        }
        if (tsMs < now - MAX_STALE_PING_MS) {
            throw new ApiException("INVALID_TIMESTAMP",
                    "Location timestamp is too old", HttpStatus.BAD_REQUEST);
        }

        LocationStore.UpdateResult update =
                locationStore.updateWithStatus(riderId, req.lat(), req.lng(), req.heading(), req.speed_kmh(), tsMs);
        LocationStore.RiderLocation loc = update.location();

        // Update order ETA & broadcast ONLY when the ping was actually accepted (never for rejected stale pings)
        if (update.accepted()) {
            orderService.onRiderLocationUpdate(riderId, loc.lat(), loc.lng(), loc.speedKmh());
        }

        Map<String, Object> locMap = new LinkedHashMap<>();
        locMap.put("rider_id", loc.riderId());
        locMap.put("lat", loc.lat());
        locMap.put("lng", loc.lng());
        locMap.put("heading", loc.heading());
        locMap.put("speed_kmh", loc.speedKmh());
        locMap.put("geohash", loc.geohash());
        locMap.put("online", loc.isOnline(now, props.getRiderOfflineSeconds()));
        locMap.put("updated_at", loc.updatedAtEpochMs() / 1000.0);
        return Map.of("ok", true, "accepted", update.accepted(), "rider_id", riderId, "location", locMap);
    }

    @GetMapping("/{riderId}/offers")
    public RiderOffersResponse getOffers(@PathVariable String riderId, HttpServletRequest httpReq) {
        verifyRiderAccess(httpReq, riderId);
        return new RiderOffersResponse(dispatchWorker.listPendingOffers(riderId));
    }

    @PostMapping("/{riderId}/offers/{offerId}/accept")
    public OrderResponse acceptOffer(
            @PathVariable String riderId,
            @PathVariable String offerId,
            HttpServletRequest httpReq
    ) {
        verifyRiderAccess(httpReq, riderId);
        return dispatchWorker.acceptOffer(riderId, offerId);
    }

    @PostMapping("/{riderId}/offers/{offerId}/decline")
    public Map<String, Object> declineOffer(
            @PathVariable String riderId,
            @PathVariable String offerId,
            HttpServletRequest httpReq
    ) {
        verifyRiderAccess(httpReq, riderId);
        return dispatchWorker.declineOffer(riderId, offerId);
    }

    private void verifyRiderAccess(HttpServletRequest httpReq, String riderId) {
        ActorPrincipal principal = AuthFilter.requirePrincipal(httpReq);
        if (principal.role() != Role.RIDER && principal.role() != Role.ADMIN) {
            throw new ApiException("FORBIDDEN", "Only riders or admins can access rider endpoints", HttpStatus.FORBIDDEN);
        }
        if (principal.role() == Role.RIDER && !principal.actorId().equals(riderId)) {
            throw new ApiException("FORBIDDEN", "Riders may only manage their own resources", HttpStatus.FORBIDDEN);
        }
    }
}
