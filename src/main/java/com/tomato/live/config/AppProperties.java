package com.tomato.live.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "tomato")
public class AppProperties {
    private String env = "development";
    private String jwtSecret = "dev-only-change-before-production-32chars-min!";
    private long jwtExpireSeconds = 86400;
    private boolean allowSseQueryToken = false;
    private String paymentWebhookSecret = "whsec_aiopen_r2_test";
    private long webhookToleranceSeconds = 300;
    private boolean autoAcceptOnPayment = false;
    private boolean enableEvalHooks = true;
    private boolean redisEnabled = false;
    private long riderOfflineSeconds = 60;
    private double dispatchRadiusKm = 5.0;
    private double dispatchMaxRadiusKm = 25.0;
    private long offerTimeoutSeconds = 30;
    private boolean enableBatching = true;
    private double batchRestaurantRadiusKm = 1.5;
    private double batchDropoffRadiusKm = 2.0;
    private double batchMaxDetourKm = 2.5;
    private boolean enableSurge = true;
    private boolean rateLimitEnabled = true;
    private int rateLimitPerMinute = 600;
    private String openaiApiKey = "";
    private String openaiModel = "gpt-4o-mini";

    public String getEnv() { return env; }
    public void setEnv(String env) { this.env = env; }
    public String getJwtSecret() { return jwtSecret; }
    public void setJwtSecret(String jwtSecret) { this.jwtSecret = jwtSecret; }
    public long getJwtExpireSeconds() { return jwtExpireSeconds; }
    public void setJwtExpireSeconds(long jwtExpireSeconds) { this.jwtExpireSeconds = jwtExpireSeconds; }
    public boolean isAllowSseQueryToken() { return allowSseQueryToken; }
    public void setAllowSseQueryToken(boolean allowSseQueryToken) { this.allowSseQueryToken = allowSseQueryToken; }
    public String getPaymentWebhookSecret() { return paymentWebhookSecret; }
    public void setPaymentWebhookSecret(String paymentWebhookSecret) { this.paymentWebhookSecret = paymentWebhookSecret; }
    public long getWebhookToleranceSeconds() { return webhookToleranceSeconds; }
    public void setWebhookToleranceSeconds(long webhookToleranceSeconds) { this.webhookToleranceSeconds = webhookToleranceSeconds; }
    public boolean isAutoAcceptOnPayment() { return autoAcceptOnPayment; }
    public void setAutoAcceptOnPayment(boolean autoAcceptOnPayment) { this.autoAcceptOnPayment = autoAcceptOnPayment; }
    public boolean isEnableEvalHooks() { return enableEvalHooks; }
    public void setEnableEvalHooks(boolean enableEvalHooks) { this.enableEvalHooks = enableEvalHooks; }
    public boolean isRedisEnabled() { return redisEnabled; }
    public void setRedisEnabled(boolean redisEnabled) { this.redisEnabled = redisEnabled; }
    public long getRiderOfflineSeconds() { return riderOfflineSeconds; }
    public void setRiderOfflineSeconds(long riderOfflineSeconds) { this.riderOfflineSeconds = riderOfflineSeconds; }
    public double getDispatchRadiusKm() { return dispatchRadiusKm; }
    public void setDispatchRadiusKm(double dispatchRadiusKm) { this.dispatchRadiusKm = dispatchRadiusKm; }
    public double getDispatchMaxRadiusKm() { return dispatchMaxRadiusKm; }
    public void setDispatchMaxRadiusKm(double dispatchMaxRadiusKm) { this.dispatchMaxRadiusKm = dispatchMaxRadiusKm; }
    public long getOfferTimeoutSeconds() { return offerTimeoutSeconds; }
    public void setOfferTimeoutSeconds(long offerTimeoutSeconds) { this.offerTimeoutSeconds = offerTimeoutSeconds; }
    public boolean isEnableBatching() { return enableBatching; }
    public void setEnableBatching(boolean enableBatching) { this.enableBatching = enableBatching; }
    public double getBatchRestaurantRadiusKm() { return batchRestaurantRadiusKm; }
    public void setBatchRestaurantRadiusKm(double batchRestaurantRadiusKm) { this.batchRestaurantRadiusKm = batchRestaurantRadiusKm; }
    public double getBatchDropoffRadiusKm() { return batchDropoffRadiusKm; }
    public void setBatchDropoffRadiusKm(double batchDropoffRadiusKm) { this.batchDropoffRadiusKm = batchDropoffRadiusKm; }
    public double getBatchMaxDetourKm() { return batchMaxDetourKm; }
    public void setBatchMaxDetourKm(double batchMaxDetourKm) { this.batchMaxDetourKm = batchMaxDetourKm; }
    public boolean isEnableSurge() { return enableSurge; }
    public void setEnableSurge(boolean enableSurge) { this.enableSurge = enableSurge; }
    public boolean isRateLimitEnabled() { return rateLimitEnabled; }
    public void setRateLimitEnabled(boolean rateLimitEnabled) { this.rateLimitEnabled = rateLimitEnabled; }
    public int getRateLimitPerMinute() { return rateLimitPerMinute; }
    public void setRateLimitPerMinute(int rateLimitPerMinute) { this.rateLimitPerMinute = rateLimitPerMinute; }
    public String getOpenaiApiKey() { return openaiApiKey; }
    public void setOpenaiApiKey(String openaiApiKey) { this.openaiApiKey = openaiApiKey; }
    public String getOpenaiModel() { return openaiModel; }
    public void setOpenaiModel(String openaiModel) { this.openaiModel = openaiModel; }
}
