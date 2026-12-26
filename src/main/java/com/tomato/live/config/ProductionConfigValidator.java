package com.tomato.live.config;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Cross-configuration startup guard ensuring unsafe dev/eval defaults can NEVER run
 * when ENV=production (even if the operator forgot SPRING_PROFILES_ACTIVE=mysql).
 */
@Component
public class ProductionConfigValidator {
    private static final String KNOWN_EVAL_WEBHOOK_SECRET = "whsec_aiopen_r2_test";

    private final AppProperties props;
    private final String datasourceUrl;

    public ProductionConfigValidator(
            AppProperties props,
            @Value("${spring.datasource.url:}") String datasourceUrl
    ) {
        this.props = props;
        this.datasourceUrl = datasourceUrl != null ? datasourceUrl : "";
    }

    @PostConstruct
    public void validate() {
        String env = props.getEnv() != null ? props.getEnv().trim().toLowerCase() : "";
        if (!"production".equals(env) && !"prod".equals(env)) {
            return;
        }
        List<String> violations = new ArrayList<>();

        if (!props.isRedisEnabled()) {
            violations.add("REDIS_ENABLED must be true in production");
        }
        if (props.isEnableEvalHooks()) {
            violations.add("ENABLE_EVAL_HOOKS must be false in production");
        }
        String jwt = props.getJwtSecret() != null ? props.getJwtSecret() : "";
        if (jwt.length() < 32 || jwt.contains("dev-only") || jwt.contains("change-before")) {
            violations.add("JWT_SECRET must be a strong non-placeholder secret (>= 32 chars) in production");
        }
        String wh = props.getPaymentWebhookSecret() != null ? props.getPaymentWebhookSecret().trim() : "";
        if (wh.length() < 16 || KNOWN_EVAL_WEBHOOK_SECRET.equals(wh)) {
            violations.add("PAYMENT_WEBHOOK_SECRET must be a strong non-default secret in production");
        }
        if (!datasourceUrl.startsWith("jdbc:mysql:")) {
            violations.add("Production requires MySQL datasource (SPRING_PROFILES_ACTIVE=mysql); found: " + datasourceUrl);
        }
        if (!violations.isEmpty()) {
            throw new IllegalStateException("Production startup configuration validation failed: "
                    + String.join("; ", violations));
        }
    }
}
