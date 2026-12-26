package com.tomato.live.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.config.AppProperties;
import com.tomato.live.model.Role;
import jakarta.annotation.PostConstruct;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Pure Java RFC 7519 HS256 JWT signer & verifier (v8):
 * - Fail-fast production secret guard (>= 32 chars, no dev placeholders).
 * - Strictly enforces header alg=HS256.
 * - Strictly requires mandatory claims: exp (valid unexpired integer), sub (non-blank string),
 *   and role (valid Role enum).
 */
@Service
public class JwtService {
    private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final AppProperties props;

    public JwtService(AppProperties props) {
        this.props = props;
    }

    @PostConstruct
    public void validateSecretForProduction() {
        String env = props.getEnv() != null ? props.getEnv().trim().toLowerCase() : "development";
        String secret = props.getJwtSecret() != null ? props.getJwtSecret().trim() : "";
        boolean isProd = env.equals("production") || env.equals("prod");
        if (isProd) {
            if (secret.length() < 32
                    || secret.toLowerCase().contains("dev-only")
                    || secret.toLowerCase().contains("change-in-production")
                    || secret.toLowerCase().contains("replace-with")) {
                throw new IllegalStateException(
                        "SECURITY ERROR: Production JWT_SECRET must be at least 32 characters and must not use a dev placeholder.");
            }
        }
    }

    public String createToken(String subject, Role role, int capacity) {
        try {
            long now = Instant.now().getEpochSecond();
            long exp = now + props.getJwtExpireSeconds();

            Map<String, Object> header = Map.of("alg", "HS256", "typ", "JWT");
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("sub", subject);
            payload.put("role", role.name().toLowerCase());
            payload.put("capacity", capacity);
            payload.put("iat", now);
            payload.put("exp", exp);

            String h = B64_ENC.encodeToString(MAPPER.writeValueAsBytes(header));
            String p = B64_ENC.encodeToString(MAPPER.writeValueAsBytes(payload));
            String sig = sign(h + "." + p, props.getJwtSecret());
            return h + "." + p + "." + sig;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign JWT", e);
        }
    }

    @SuppressWarnings("unchecked")
    public ActorPrincipal verifyToken(String token) {
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            throw new ApiException("UNAUTHORIZED", "Malformed JWT token", HttpStatus.UNAUTHORIZED);
        }
        try {
            Map<String, Object> header = MAPPER.readValue(B64_DEC.decode(parts[0]), Map.class);
            if (!"HS256".equals(header.get("alg"))) {
                throw new ApiException("UNAUTHORIZED", "Unsupported JWT signing algorithm", HttpStatus.UNAUTHORIZED);
            }
        } catch (ApiException ae) {
            throw ae;
        } catch (Exception e) {
            throw new ApiException("UNAUTHORIZED", "Invalid JWT header", HttpStatus.UNAUTHORIZED);
        }

        String expected = sign(parts[0] + "." + parts[1], props.getJwtSecret());
        if (!MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                parts[2].getBytes(StandardCharsets.UTF_8))) {
            throw new ApiException("UNAUTHORIZED", "Invalid JWT signature", HttpStatus.UNAUTHORIZED);
        }
        try {
            Map<String, Object> claims = MAPPER.readValue(B64_DEC.decode(parts[1]), Map.class);

            Object expObj = claims.get("exp");
            if (!(expObj instanceof Integer || expObj instanceof Long)) {
                throw new ApiException("UNAUTHORIZED", "JWT exp claim must be a valid integer timestamp", HttpStatus.UNAUTHORIZED);
            }
            long expSec = ((Number) expObj).longValue();
            long nowSec = Instant.now().getEpochSecond();
            if (expSec <= 0 || nowSec >= expSec) {
                throw new ApiException("TOKEN_EXPIRED", "JWT token has expired", HttpStatus.UNAUTHORIZED);
            }
            if (expSec > nowSec + (30L * 24L * 3600L)) {
                throw new ApiException("UNAUTHORIZED", "JWT exp claim exceeds maximum allowed lifetime", HttpStatus.UNAUTHORIZED);
            }

            Object subObj = claims.get("sub");
            if (!(subObj instanceof String sub) || sub.isBlank()) {
                throw new ApiException("UNAUTHORIZED", "JWT is missing mandatory sub claim", HttpStatus.UNAUTHORIZED);
            }

            Object roleObj = claims.get("role");
            if (!(roleObj instanceof String roleStr) || roleStr.isBlank()) {
                throw new ApiException("UNAUTHORIZED", "JWT is missing mandatory role claim", HttpStatus.UNAUTHORIZED);
            }
            Role role = Role.valueOf(roleStr.trim().toUpperCase());

            Object iatObj = claims.get("iat");
            if (!(iatObj instanceof Integer || iatObj instanceof Long)) {
                throw new ApiException("UNAUTHORIZED", "JWT is missing mandatory integer iat claim", HttpStatus.UNAUTHORIZED);
            }
            long iatSec = ((Number) iatObj).longValue();
            if (iatSec <= 0 || iatSec > nowSec + 60L || iatSec > expSec) {
                throw new ApiException("UNAUTHORIZED", "JWT iat claim is invalid", HttpStatus.UNAUTHORIZED);
            }

            Object capObj = claims.get("capacity");
            if (!(capObj instanceof Integer || capObj instanceof Long)) {
                throw new ApiException("UNAUTHORIZED", "JWT is missing mandatory integer capacity claim", HttpStatus.UNAUTHORIZED);
            }
            long capLong = ((Number) capObj).longValue();
            if (role == Role.RIDER && (capLong < 1L || capLong > 20L)) {
                throw new ApiException("UNAUTHORIZED", "Rider JWT capacity claim must be between 1 and 20", HttpStatus.UNAUTHORIZED);
            }
            if (role != Role.RIDER && (capLong < 0L || capLong > 20L)) {
                throw new ApiException("UNAUTHORIZED", "JWT capacity claim out of allowed range", HttpStatus.UNAUTHORIZED);
            }
            int cap = (int) capLong;
            return new ActorPrincipal(sub.trim(), role, cap);
        } catch (ApiException ae) {
            throw ae;
        } catch (Exception e) {
            throw new ApiException("UNAUTHORIZED", "Invalid JWT payload", HttpStatus.UNAUTHORIZED);
        }
    }

    private String sign(String data, String secret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return B64_ENC.encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("HMAC signing failed", e);
        }
    }
}
