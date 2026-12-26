package com.tomato.live.api;

import com.tomato.live.core.ApiException;
import com.tomato.live.core.JwtService;
import com.tomato.live.dto.ApiDtos.LoginRequest;
import com.tomato.live.dto.ApiDtos.RegisterRequest;
import com.tomato.live.dto.ApiDtos.TokenResponse;
import com.tomato.live.model.ActorEntity;
import com.tomato.live.model.Role;
import com.tomato.live.repo.ActorRepository;
import com.tomato.live.store.LocationStore;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.web.bind.annotation.*;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

@RestController
@RequestMapping("/api/auth")
@Tag(name = "auth")
public class AuthController {
    private static final int MAX_BCRYPT_BYTES = 72;

    private final ActorRepository actorRepo;
    private final JwtService jwtService;
    private final LocationStore locationStore;
    private final PasswordEncoder passwordEncoder = new BCryptPasswordEncoder(12);

    public AuthController(ActorRepository actorRepo, JwtService jwtService, LocationStore locationStore) {
        this.actorRepo = actorRepo;
        this.jwtService = jwtService;
        this.locationStore = locationStore;
    }

    @PostMapping("/register")
    public ResponseEntity<TokenResponse> register(@Valid @RequestBody RegisterRequest req) {
        Role role;
        try {
            role = Role.valueOf(req.role().trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new ApiException("VALIDATION_ERROR", "Role must be customer, restaurant, or rider",
                    HttpStatus.UNPROCESSABLE_ENTITY);
        }

        // Block public ADMIN self-registration
        if (role == Role.ADMIN) {
            throw new ApiException("ADMIN_REGISTRATION_FORBIDDEN",
                    "Public registration cannot create ADMIN accounts", HttpStatus.FORBIDDEN);
        }

        // Aligned role-specific capacity validation (1..5 across DTO, controller, and JWT)
        int capacity = 0;
        if (role == Role.RIDER) {
            capacity = req.capacity() != null ? req.capacity() : 2;
            if (capacity < 1 || capacity > 5) {
                throw new ApiException("VALIDATION_ERROR",
                        "Rider capacity must be between 1 and 5", HttpStatus.UNPROCESSABLE_ENTITY);
            }
        } else if (req.capacity() != null) {
            throw new ApiException("VALIDATION_ERROR",
                    "Capacity can only be specified for rider accounts", HttpStatus.UNPROCESSABLE_ENTITY);
        }

        if (req.password() == null || req.password().length() < 8) {
            throw new ApiException("VALIDATION_ERROR",
                    "Password must be at least 8 characters long", HttpStatus.UNPROCESSABLE_ENTITY);
        }
        if (req.password().getBytes(StandardCharsets.UTF_8).length > MAX_BCRYPT_BYTES) {
            throw new ApiException("VALIDATION_ERROR",
                    "Password must not exceed 72 UTF-8 bytes", HttpStatus.UNPROCESSABLE_ENTITY);
        }

        String email = req.email().trim().toLowerCase();
        if (actorRepo.findByEmail(email).isPresent()) {
            throw new ApiException("EMAIL_EXISTS", "An account with this email already exists", HttpStatus.CONFLICT);
        }

        long now = System.currentTimeMillis();
        String id = role.name().toLowerCase().substring(0, 3) + "_"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 10);

        ActorEntity a = new ActorEntity();
        a.setId(id);
        a.setRole(role);
        a.setName(req.name() != null && !req.name().isBlank() ? req.name() : id);
        a.setEmail(email);
        // Salted BCrypt password hashing (cost 12)
        a.setPasswordHash(passwordEncoder.encode(req.password()));
        a.setCapacity(capacity);
        a.setActiveOrders(0);
        if (req.location() != null) {
            a.setLat(req.location().lat());
            a.setLng(req.location().lng());
        }
        a.setCreatedAtEpochMs(now);

        try {
            actorRepo.saveAndFlush(a);
        } catch (DataIntegrityViolationException dup) {
            throw new ApiException("EMAIL_EXISTS", "An account with this email already exists", HttpStatus.CONFLICT);
        }

        if (role == Role.RIDER && req.location() != null) {
            try {
                locationStore.update(id, req.location().lat(), req.location().lng(), null, null, now);
            } catch (RuntimeException ex) {
                // Compensate DB account creation so rider row does not exist without initial Redis location
                actorRepo.deleteById(id);
                throw new ApiException("LOCATION_STORE_UNAVAILABLE",
                        "Could not initialize rider location; registration rolled back", HttpStatus.SERVICE_UNAVAILABLE);
            }
        }

        String token = jwtService.createToken(id, role, capacity);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(new TokenResponse(token, "bearer", id, role.name().toLowerCase()));
    }

    @PostMapping("/login")
    public TokenResponse login(@Valid @RequestBody LoginRequest req) {
        ActorEntity a = actorRepo.findByEmail(req.email().trim().toLowerCase())
                .orElseThrow(() -> new ApiException("INVALID_CREDENTIALS", "Invalid email or password", HttpStatus.UNAUTHORIZED));
        if (a.getPasswordHash() == null || !passwordEncoder.matches(req.password(), a.getPasswordHash())) {
            throw new ApiException("INVALID_CREDENTIALS", "Invalid email or password", HttpStatus.UNAUTHORIZED);
        }
        String token = jwtService.createToken(a.getId(), a.getRole(), a.getCapacity());
        return new TokenResponse(token, "bearer", a.getId(), a.getRole().name().toLowerCase());
    }
}
