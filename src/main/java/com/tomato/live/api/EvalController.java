package com.tomato.live.api;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.JwtService;
import com.tomato.live.dto.ApiDtos.*;
import com.tomato.live.model.ActorEntity;
import com.tomato.live.model.Role;
import com.tomato.live.repo.ActorRepository;
import com.tomato.live.store.LocationStore;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * Exact automated evaluation hook gated by ENABLE_EVAL_HOOKS env flag.
 */
@RestController
@RequestMapping("/api/eval")
@Tag(name = "eval")
public class EvalController {
    private final AppProperties props;
    private final ActorRepository actorRepo;
    private final LocationStore locationStore;
    private final JwtService jwtService;

    public EvalController(AppProperties props, ActorRepository actorRepo,
                          LocationStore locationStore, JwtService jwtService) {
        this.props = props;
        this.actorRepo = actorRepo;
        this.locationStore = locationStore;
        this.jwtService = jwtService;
    }

    @PostMapping("/actors")
    @Transactional
    public EvalActorsResponse createActors(@Valid @RequestBody EvalActorsRequest req) {
        if (!props.isEnableEvalHooks()) {
            throw new ApiException("EVAL_HOOKS_DISABLED", "Eval hooks are disabled on this deployment", HttpStatus.NOT_FOUND);
        }
        if (req.riders() < 0 || req.riders() > 500
                || req.restaurants() < 0 || req.restaurants() > 100
                || req.customers() < 0 || req.customers() > 500) {
            throw new ApiException("EVAL_LIMIT_EXCEEDED",
                    "Actor counts exceed safe limits (riders<=500, restaurants<=100, customers<=500)",
                    HttpStatus.BAD_REQUEST);
        }
        int capacity = req.riderCapacity() != null ? req.riderCapacity() : 2;
        if (capacity < 1 || capacity > 5) {
            throw new ApiException("INVALID_CAPACITY",
                    "Eval rider_capacity must be between 1 and 5", HttpStatus.BAD_REQUEST);
        }
        long now = System.currentTimeMillis();
        Random rng = new Random(42L);

        List<EvalRiderDto> riders = new ArrayList<>();
        List<EvalSimpleActorDto> restaurants = new ArrayList<>();
        List<EvalSimpleActorDto> customers = new ArrayList<>();
        List<String> redisSeededRiders = new ArrayList<>();

        try {
            for (int i = 0; i < req.riders(); i++) {
                String id = "rid_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
                double lat = req.near().lat() + (rng.nextDouble() - 0.5) * 0.03;
                double lng = req.near().lng() + (rng.nextDouble() - 0.5) * 0.03;
                ActorEntity a = new ActorEntity();
                a.setId(id);
                a.setRole(Role.RIDER);
                a.setName("Eval Rider " + (i + 1));
                a.setCapacity(capacity);
                a.setActiveOrders(0);
                a.setLat(lat);
                a.setLng(lng);
                a.setCreatedAtEpochMs(now);
                actorRepo.save(a);
                locationStore.update(id, lat, lng, null, 24.0, now);
                redisSeededRiders.add(id);
                riders.add(new EvalRiderDto(id, jwtService.createToken(id, Role.RIDER, capacity), capacity));
            }

        for (int i = 0; i < req.restaurants(); i++) {
            String id = "res_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
            double lat = req.near().lat() + (rng.nextDouble() - 0.5) * 0.016;
            double lng = req.near().lng() + (rng.nextDouble() - 0.5) * 0.016;
            ActorEntity a = new ActorEntity();
            a.setId(id);
            a.setRole(Role.RESTAURANT);
            a.setName("Eval Restaurant " + (i + 1));
            a.setCapacity(100);
            a.setActiveOrders(0);
            a.setLat(lat);
            a.setLng(lng);
            a.setCreatedAtEpochMs(now);
            actorRepo.save(a);
            restaurants.add(new EvalSimpleActorDto(id, jwtService.createToken(id, Role.RESTAURANT, 100)));
        }

        for (int i = 0; i < req.customers(); i++) {
            String id = "cus_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
            ActorEntity a = new ActorEntity();
            a.setId(id);
            a.setRole(Role.CUSTOMER);
            a.setName("Eval Customer " + (i + 1));
            a.setCapacity(1);
            a.setActiveOrders(0);
            a.setLat(req.near().lat());
            a.setLng(req.near().lng());
            a.setCreatedAtEpochMs(now);
            actorRepo.save(a);
            customers.add(new EvalSimpleActorDto(id, jwtService.createToken(id, Role.CUSTOMER, 1)));
        }

            return new EvalActorsResponse(riders, restaurants, customers);
        } catch (RuntimeException ex) {
            for (String rid : redisSeededRiders) {
                locationStore.remove(rid);
            }
            throw ex;
        }
    }
}
