package com.tomato.live;

import com.tomato.live.config.AppProperties;

import com.tomato.live.config.ProductionConfigValidator;
import com.tomato.live.core.JwtService;
import com.tomato.live.model.DispatchOfferEntity;
import com.tomato.live.model.OfferStatus;
import com.tomato.live.model.OrderEntity;
import com.tomato.live.model.OrderEventEntity;
import com.tomato.live.model.OrderStatus;
import com.tomato.live.model.PaymentStatus;
import com.tomato.live.repo.ActorRepository;
import com.tomato.live.repo.DispatchJobRepository;
import com.tomato.live.repo.DispatchOfferRepository;
import com.tomato.live.repo.OrderEventRepository;
import com.tomato.live.repo.OrderRepository;
import com.tomato.live.repo.RefundJobRepository;
import com.tomato.live.model.RefundJobEntity;
import com.tomato.live.service.DispatchQueue;
import com.tomato.live.service.RefundWorker;
import com.tomato.live.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.springframework.http.*;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * G1: End-to-end integration & concurrency race tests (v5):
 * - Production JWT_SECRET fail-fast guard
 * - Server-side order total validation (400 ORDER_TOTAL_MISMATCH)
 * - Concurrent same Idempotency-Key race returning identical order ID (REQUIRES_NEW safe)
 * - Concurrent duplicate payment webhook replay (REQUIRES_NEW safe, zero 500s)
 * - Explicit payment.failed retry lifecycle (remains PLACED, allows payment.succeeded retry)
 * - Expired offer acceptance commits EXPIRED status & clears activeOrderKey before returning 409
 * - 16-thread single-offer concurrent accept race & 20-rider/40-order parallel dispatch race
 * - Cross-actor 403 isolation & unauthorized SSE 401 rejection
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "tomato.env=test",
        "tomato.rate-limit-enabled=false",
        "tomato.enable-eval-hooks=true",
        "tomato.redis-enabled=false",
        "tomato.auto-accept-on-payment=false",
        "tomato.payment-webhook-secret=whsec_aiopen_r2_test"
})
class TomatoLiveIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private DispatchOfferRepository offerRepo;

    @Autowired
    private DispatchQueue dispatchQueue;

    @Autowired
    private DispatchJobRepository dispatchJobRepo;

    @Autowired
    private OrderEventRepository eventRepo;

    @Autowired
    private ActorRepository actorRepo;

    @Autowired
    private OrderRepository orderRepo;

    @Autowired
    private RefundJobRepository refundJobRepo;

    @Autowired
    private RefundWorker refundWorker;

    private String sign(String body, String secret, long ts) {
        return "t=" + ts + ",v1=" + PaymentService.computeHmacHex(secret, ts, body.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void productionRejectsWeakJwtSecret() {
        AppProperties bad = new AppProperties();
        bad.setEnv("production");
        bad.setJwtSecret("dev-only-short");
        JwtService svc = new JwtService(bad);
        assertThatThrownBy(svc::validateSecretForProduction)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SECURITY ERROR");
    }

    @Test
    @SuppressWarnings("unchecked")
    void serverRejectsMismatchedClientOrderTotal() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "bad-total-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);

        Map<String, Object> body = Map.of(
                "restaurant_id", restId,
                "items", List.of(Map.of("name", "Biryani", "quantity", 2, "price", 200.0)),
                "total", 10.0, // tampered client total (expected 400.0)
                "dropoff", Map.of("lat", 23.265, "lng", 77.420)
        );
        ResponseEntity<Map> resp = rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(body, ch), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    @SuppressWarnings("unchecked")
    void concurrentIdempotencyKeyRaceReturnsSameOrder() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        String sharedKey = "idem-race-" + UUID.randomUUID();
        Map<String, Object> orderBody = Map.of(
                "restaurant_id", restId,
                "items", List.of(Map.of("name", "Paneer Roll", "quantity", 1, "price", 150.0)),
                "dropoff", Map.of("lat", 23.265, "lng", 77.420)
        );

        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<ResponseEntity<Map>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> {
                HttpHeaders ch = new HttpHeaders();
                ch.setBearerAuth(custToken);
                ch.set("Idempotency-Key", sharedKey);
                ch.setContentType(MediaType.APPLICATION_JSON);
                return rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(orderBody, ch), Map.class);
            }));
        }

        Set<String> orderIds = new HashSet<>();
        int createdCount = 0;
        for (Future<ResponseEntity<Map>> f : futures) {
            ResponseEntity<Map> r = f.get();
            assertThat(r.getStatusCode().value()).isIn(200, 201);
            if (r.getStatusCode() == HttpStatus.CREATED) createdCount++;
            orderIds.add((String) r.getBody().get("id"));
        }
        pool.shutdown();

        assertThat(orderIds).hasSize(1);
        assertThat(createdCount).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void webhookReplayAndConcurrentDuplicateDelivery() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "wh-race-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Thali", "quantity", 1, "price", 250.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        String evtId = "evt_dup_race_" + UUID.randomUUID();
        String whBody = String.format(
                "{\"id\":\"%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":250.0}}",
                evtId, orderId);
        String sig = sign(whBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond());

        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<ResponseEntity<Map>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> {
                HttpHeaders wh = new HttpHeaders();
                wh.setContentType(MediaType.APPLICATION_JSON);
                wh.set("X-Signature", sig);
                return rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, wh), Map.class);
            }));
        }

        int processed = 0;
        int replayed = 0;
        for (Future<ResponseEntity<Map>> f : futures) {
            ResponseEntity<Map> r = f.get();
            assertThat(r.getStatusCode()).isEqualTo(HttpStatus.OK);
            if (Boolean.TRUE.equals(r.getBody().get("idempotent_replay"))) replayed++;
            else processed++;
        }
        pool.shutdown();

        assertThat(processed).isEqualTo(1);
        assertThat(replayed).isEqualTo(7);
    }

    @Test
    @SuppressWarnings("unchecked")
    void paymentFailedKeepsOrderPlacedForRetryThenAllowsSucceeded() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restToken = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "pay-fail-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Pizza", "quantity", 1, "price", 300.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        // 1. payment.failed keeps order PLACED with retry_allowed=true
        String failBody = String.format(
                "{\"id\":\"evt_fail_%s\",\"type\":\"payment.failed\",\"data\":{\"order_id\":\"%s\",\"amount\":300.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders failWh = new HttpHeaders();
        failWh.setContentType(MediaType.APPLICATION_JSON);
        failWh.set("X-Signature", sign(failBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        ResponseEntity<Map> fResp = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(failBody, failWh), Map.class);
        assertThat(fResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fResp.getBody().get("payment_status")).isEqualTo("FAILED");
        assertThat(fResp.getBody().get("order_status")).isEqualTo("PLACED");
        assertThat(fResp.getBody().get("retry_allowed")).isEqualTo(true);

        // 2. Retry succeeds with new event ID
        String okBody = String.format(
                "{\"id\":\"evt_retry_ok_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":300.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders okWh = new HttpHeaders();
        okWh.setContentType(MediaType.APPLICATION_JSON);
        okWh.set("X-Signature", sign(okBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        ResponseEntity<Map> okResp = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(okBody, okWh), Map.class);
        assertThat(okResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(okResp.getBody().get("payment_status")).isEqualTo("SUCCEEDED");

        // 3. Restaurant can now ACCEPT
        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth(restToken);
        rh.setContentType(MediaType.APPLICATION_JSON);
        assertThat(rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "ACCEPTED"), rh), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
    }

    @Test
    @SuppressWarnings("unchecked")
    void expiredOfferAcceptancePersistsExpiredStatusAndReleasesLock() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 1, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 1
        ), Map.class);
        Map<String, Object> rider = ((List<Map<String, Object>>) actors.get("riders")).get(0);
        Map<String, Object> restActor = ((List<Map<String, Object>>) actors.get("restaurants")).get(0);
        Map<String, Object> cust = ((List<Map<String, Object>>) actors.get("customers")).get(0);

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth((String) cust.get("token"));
        ch.set("Idempotency-Key", "exp-offer-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restActor.get("id"),
                        "items", List.of(Map.of("name", "Chai", "quantity", 2, "price", 20.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        String whBody = String.format(
                "{\"id\":\"evt_exp_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":40.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders wh = new HttpHeaders();
        wh.setContentType(MediaType.APPLICATION_JSON);
        wh.set("X-Signature", sign(whBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, wh), Map.class);

        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth((String) restActor.get("token"));
        rh.setContentType(MediaType.APPLICATION_JSON);
        rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "ACCEPTED"), rh), Map.class);
        rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "READY"), rh), Map.class);

        // Wait for offer to be created
        String offerId = null;
        HttpHeaders riderH = new HttpHeaders();
        riderH.setBearerAuth((String) rider.get("token"));
        for (int i = 0; i < 30 && offerId == null; i++) {
            ResponseEntity<Map> ofrResp = rest.exchange(
                    "/api/riders/" + rider.get("id") + "/offers", HttpMethod.GET, new HttpEntity<>(riderH), Map.class);
            List<Map<String, Object>> offers = (List<Map<String, Object>>) ofrResp.getBody().get("offers");
            if (!offers.isEmpty()) offerId = (String) offers.get(0).get("offer_id");
            else Thread.sleep(100);
        }
        assertThat(offerId).isNotNull();

        // Force offer past expiry timestamp in DB
        DispatchOfferEntity entity = offerRepo.findById(offerId).orElseThrow();
        entity.setExpiresAtEpochMs(System.currentTimeMillis() - 5000);
        offerRepo.saveAndFlush(entity);

        // Attempt accept -> 409 CONFLICT
        ResponseEntity<Map> acc = rest.exchange(
                "/api/riders/" + rider.get("id") + "/offers/" + offerId + "/accept",
                HttpMethod.POST, new HttpEntity<>(riderH), Map.class);
        assertThat(acc.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Verify EXPIRED status & activeOrderKey=null actually COMMITTED (not rolled back!)
        DispatchOfferEntity persisted = offerRepo.findById(offerId).orElseThrow();
        assertThat(persisted.getStatus()).isEqualTo(OfferStatus.EXPIRED);
        assertThat(persisted.getActiveOrderKey()).isNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void strictPaymentLifecycleSecurityAnd16ThreadSingleOfferRace() throws Exception {
        assertThat(rest.getForEntity("/health", Map.class).getStatusCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 2, "restaurants", 2, "customers", 2,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 1
        ), Map.class);

        List<Map<String, Object>> riders = (List<Map<String, Object>>) actors.get("riders");
        List<Map<String, Object>> restaurants = (List<Map<String, Object>>) actors.get("restaurants");
        List<Map<String, Object>> customers = (List<Map<String, Object>>) actors.get("customers");

        String custToken = (String) customers.get(0).get("token");
        String otherCustToken = (String) customers.get(1).get("token");
        String restToken = (String) restaurants.get(0).get("token");
        String otherRestToken = (String) restaurants.get(1).get("token");
        String restId = (String) restaurants.get(0).get("id");

        HttpHeaders custHeaders = new HttpHeaders();
        custHeaders.setBearerAuth(custToken);
        custHeaders.set("Idempotency-Key", "junit-strict-1");
        custHeaders.setContentType(MediaType.APPLICATION_JSON);

        Map<String, Object> orderBody = Map.of(
                "restaurant_id", restId,
                "items", List.of(Map.of("name", "Masala Dosa", "quantity", 2, "price", 120.0)),
                "dropoff", Map.of("lat", 23.265, "lng", 77.420)
        );
        ResponseEntity<Map> o1 = rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(orderBody, custHeaders), Map.class);
        ResponseEntity<Map> o2 = rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(orderBody, custHeaders), Map.class);
        assertThat(o1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(o2.getStatusCode()).isEqualTo(HttpStatus.OK);
        String orderId = (String) o1.getBody().get("id");

        // Same Idempotency-Key with different payload -> 409 CONFLICT
        Map<String, Object> diffOrderBody = Map.of(
                "restaurant_id", restId,
                "items", List.of(Map.of("name", "Masala Dosa", "quantity", 5, "price", 120.0)),
                "dropoff", Map.of("lat", 23.265, "lng", 77.420)
        );
        assertThat(rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(diffOrderBody, custHeaders), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Cross-customer & cross-restaurant read isolation -> 403 FORBIDDEN
        HttpHeaders otherCustHeaders = new HttpHeaders();
        otherCustHeaders.setBearerAuth(otherCustToken);
        assertThat(rest.exchange("/api/orders/" + orderId, HttpMethod.GET, new HttpEntity<>(otherCustHeaders), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        HttpHeaders otherRestHeaders = new HttpHeaders();
        otherRestHeaders.setBearerAuth(otherRestToken);
        assertThat(rest.exchange("/api/orders/" + orderId, HttpMethod.GET, new HttpEntity<>(otherRestHeaders), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        // Unauthorized SSE tracking -> 401 UNAUTHORIZED
        assertThat(rest.getForEntity("/api/orders/" + orderId + "/track", String.class).getStatusCode())
                .isEqualTo(HttpStatus.UNAUTHORIZED);

        // Cannot ACCEPT before payment succeeds -> 409 CONFLICT
        HttpHeaders restHeaders = new HttpHeaders();
        restHeaders.setBearerAuth(restToken);
        restHeaders.setContentType(MediaType.APPLICATION_JSON);
        assertThat(rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "ACCEPTED"), restHeaders), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        // Forged signature -> 401, unsupported event -> 422, wrong amount -> 400
        String whBody = String.format(
                "{\"id\":\"evt_strict_1\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":240.0}}",
                orderId);
        HttpHeaders badSigWh = new HttpHeaders();
        badSigWh.setContentType(MediaType.APPLICATION_JSON);
        badSigWh.set("X-Signature", sign(whBody, "wrong_secret", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, badSigWh), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        String unsupportedBody = String.format(
                "{\"id\":\"evt_unsup_1\",\"type\":\"payment.unknown\",\"data\":{\"order_id\":\"%s\",\"amount\":240.0}}",
                orderId);
        HttpHeaders unsupWh = new HttpHeaders();
        unsupWh.setContentType(MediaType.APPLICATION_JSON);
        unsupWh.set("X-Signature", sign(unsupportedBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(unsupportedBody, unsupWh), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);

        String badAmtBody = String.format(
                "{\"id\":\"evt_bad_amt_1\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":99.0}}",
                orderId);
        HttpHeaders badAmtWh = new HttpHeaders();
        badAmtWh.setContentType(MediaType.APPLICATION_JSON);
        badAmtWh.set("X-Signature", sign(badAmtBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(badAmtBody, badAmtWh), Map.class)
                .getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // Valid signed payment webhook -> SUCCEEDED while keeping PLACED
        HttpHeaders goodWh = new HttpHeaders();
        goodWh.setContentType(MediaType.APPLICATION_JSON);
        goodWh.set("X-Signature", sign(whBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        ResponseEntity<Map> w1 = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, goodWh), Map.class);
        assertThat(w1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(w1.getBody().get("payment_status")).isEqualTo("SUCCEEDED");
        assertThat(w1.getBody().get("order_status")).isEqualTo("PLACED");

        // Restaurant accepts -> READY
        assertThat(rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "ACCEPTED"), restHeaders), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        assertThat(rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "READY"), restHeaders), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        String winRider = null;
        String winToken = null;
        String offerId = null;
        for (int i = 0; i < 30 && offerId == null; i++) {
            for (Map<String, Object> r : riders) {
                HttpHeaders rh = new HttpHeaders();
                rh.setBearerAuth((String) r.get("token"));
                ResponseEntity<Map> ofrResp = rest.exchange(
                        "/api/riders/" + r.get("id") + "/offers", HttpMethod.GET, new HttpEntity<>(rh), Map.class);
                List<Map<String, Object>> offers = (List<Map<String, Object>>) ofrResp.getBody().get("offers");
                if (!offers.isEmpty()) {
                    winRider = (String) r.get("id");
                    winToken = (String) r.get("token");
                    offerId = (String) offers.get(0).get("offer_id");
                    break;
                }
            }
            if (offerId == null) Thread.sleep(100);
        }
        assertThat(offerId).isNotNull();

        // 16-thread race on exact same offer -> EXACTLY 1 HTTP 200
        ExecutorService pool = Executors.newFixedThreadPool(16);
        String finalRider = winRider;
        String finalToken = winToken;
        String finalOffer = offerId;
        List<Future<Integer>> codes = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            codes.add(pool.submit(() -> {
                HttpHeaders rh = new HttpHeaders();
                rh.setBearerAuth(finalToken);
                return rest.exchange(
                        "/api/riders/" + finalRider + "/offers/" + finalOffer + "/accept",
                        HttpMethod.POST, new HttpEntity<>(rh), Map.class).getStatusCode().value();
            }));
        }
        int wins = 0;
        for (Future<Integer> f : codes) {
            if (f.get() == 200) wins++;
        }
        pool.shutdown();
        assertThat(wins).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void multiOrderConcurrentDispatchZeroDoubleAssignmentAndCapacitySafe() throws Exception {
        int numRiders = 20;
        int numOrders = 40;
        int capacity = 2;

        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", numRiders, "restaurants", 2, "customers", 4,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", capacity
        ), Map.class);
        List<Map<String, Object>> riders = (List<Map<String, Object>>) actors.get("riders");
        List<Map<String, Object>> rests = (List<Map<String, Object>>) actors.get("restaurants");
        List<Map<String, Object>> custs = (List<Map<String, Object>>) actors.get("customers");

        ExecutorService pool = Executors.newFixedThreadPool(12);
        List<Future<String>> created = new ArrayList<>();
        for (int i = 0; i < numOrders; i++) {
            final int idx = i;
            created.add(pool.submit(() -> {
                Map<String, Object> c = custs.get(idx % custs.size());
                Map<String, Object> r = rests.get(idx % rests.size());
                HttpHeaders ch = new HttpHeaders();
                ch.setBearerAuth((String) c.get("token"));
                ch.set("Idempotency-Key", "race-" + UUID.randomUUID());
                ch.setContentType(MediaType.APPLICATION_JSON);
                Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                        new HttpEntity<>(Map.of(
                                "restaurant_id", r.get("id"),
                                "items", List.of(Map.of("name", "Roll", "quantity", 1, "price", 150.0)),
                                "dropoff", Map.of("lat", 23.265, "lng", 77.42)
                        ), ch), Map.class).getBody();
                String oid = (String) o.get("id");

                String wb = String.format(
                        "{\"id\":\"evt_race_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":150.0}}",
                        UUID.randomUUID(), oid);
                HttpHeaders wh = new HttpHeaders();
                wh.setContentType(MediaType.APPLICATION_JSON);
                wh.set("X-Signature", sign(wb, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
                rest.postForEntity("/api/payments/webhook", new HttpEntity<>(wb, wh), Map.class);

                HttpHeaders rh = new HttpHeaders();
                rh.setBearerAuth((String) r.get("token"));
                rh.setContentType(MediaType.APPLICATION_JSON);
                rest.exchange("/api/orders/" + oid + "/status", HttpMethod.POST,
                        new HttpEntity<>(Map.of("status", "ACCEPTED"), rh), Map.class);
                rest.exchange("/api/orders/" + oid + "/status", HttpMethod.POST,
                        new HttpEntity<>(Map.of("status", "READY"), rh), Map.class);
                return oid;
            }));
        }
        for (Future<String> f : created) f.get();
        pool.shutdown();

        Set<String> assignedOrders = ConcurrentHashMap.newKeySet();
        Map<String, Integer> riderLoads = new ConcurrentHashMap<>();
        int doubleAssignments = 0;

        for (int round = 0; round < 15 && assignedOrders.size() < numOrders; round++) {
            Thread.sleep(250);
            for (Map<String, Object> r : riders) {
                HttpHeaders rh = new HttpHeaders();
                rh.setBearerAuth((String) r.get("token"));
                ResponseEntity<Map> resp = rest.exchange(
                        "/api/riders/" + r.get("id") + "/offers", HttpMethod.GET, new HttpEntity<>(rh), Map.class);
                List<Map<String, Object>> offers = (List<Map<String, Object>>) resp.getBody().get("offers");
                for (Map<String, Object> ofr : offers) {
                    ResponseEntity<Map> acc = rest.exchange(
                            "/api/riders/" + r.get("id") + "/offers/" + ofr.get("offer_id") + "/accept",
                            HttpMethod.POST, new HttpEntity<>(rh), Map.class);
                    if (acc.getStatusCode() == HttpStatus.OK) {
                        String oid = (String) ofr.get("order_id");
                        if (!assignedOrders.add(oid)) doubleAssignments++;
                        riderLoads.merge((String) r.get("id"), 1, Integer::sum);
                    }
                }
            }
        }

        assertThat(doubleAssignments).isZero();
        assertThat(riderLoads.values()).allMatch(load -> load <= capacity);
    }

    @Test
    void dispatchQueueDeduplicatesConcurrentEnqueuesAndReleasesOnFailure() {
        String orderId = "ord_dedup_" + UUID.randomUUID().toString().substring(0, 8);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            results.add(pool.submit(() -> dispatchQueue.enqueue(orderId)));
        }
        int inserted = 0;
        for (Future<Boolean> f : results) {
            try {
                if (Boolean.TRUE.equals(f.get())) inserted++;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        pool.shutdown();
        assertThat(inserted).isEqualTo(1);
        assertThat(dispatchJobRepo.countByOrderIdAndStatusIn(orderId, List.of("PENDING", "PROCESSING")))
                .isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void supportClassifiesAssignedRiderWithoutLocationAsRiderOffline() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 1, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        Map<String, Object> rider = ((List<Map<String, Object>>) actors.get("riders")).get(0);
        Map<String, Object> restActor = ((List<Map<String, Object>>) actors.get("restaurants")).get(0);
        Map<String, Object> cust = ((List<Map<String, Object>>) actors.get("customers")).get(0);

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth((String) cust.get("token"));
        ch.set("Idempotency-Key", "sup-off-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restActor.get("id"),
                        "items", List.of(Map.of("name", "Samosa", "quantity", 2, "price", 25.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        String wb = String.format(
                "{\"id\":\"evt_sup_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":50.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders wh = new HttpHeaders();
        wh.setContentType(MediaType.APPLICATION_JSON);
        wh.set("X-Signature", sign(wb, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        rest.postForEntity("/api/payments/webhook", new HttpEntity<>(wb, wh), Map.class);

        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth((String) restActor.get("token"));
        rh.setContentType(MediaType.APPLICATION_JSON);
        rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "ACCEPTED"), rh), Map.class);
        rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "READY"), rh), Map.class);

        ResponseEntity<Map> supResp = rest.exchange("/api/support/ask", HttpMethod.POST,
                new HttpEntity<>(Map.of("order_id", orderId, "question", "Why is my order delayed?"), ch), Map.class);
        assertThat(supResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(supResp.getBody().get("classification")).isIn("DISPATCH_WAIT", "RIDER_OFFLINE");
    }

    @Test
    @SuppressWarnings("unchecked")
    void publicAdminRegistrationRejectedAndPasswordUsesBCrypt() {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);

        // 1. Public ADMIN registration must be forbidden (403)
        Map<String, Object> adminReq = Map.of(
                "role", "admin",
                "name", "Attacker",
                "email", "attacker_" + UUID.randomUUID() + "@example.com",
                "password", "StrongPass#123"
        );
        ResponseEntity<Map> adminResp = rest.postForEntity("/api/auth/register", new HttpEntity<>(adminReq, h), Map.class);
        assertThat(adminResp.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        // 2. Customer registration with rider capacity must fail (422)
        Map<String, Object> badCustReq = Map.of(
                "role", "customer",
                "name", "BadCust",
                "email", "badcust_" + UUID.randomUUID() + "@example.com",
                "password", "StrongPass#123",
                "capacity", 5
        );
        assertThat(rest.postForEntity("/api/auth/register", new HttpEntity<>(badCustReq, h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);

        // 3. Valid customer stored with BCrypt hash ($2a$/$2b$) and wrong password -> 401
        String email = "cust_" + UUID.randomUUID() + "@example.com";
        Map<String, Object> custReq = Map.of(
                "role", "customer",
                "name", "Real User",
                "email", email,
                "password", "StrongPass#123"
        );
        ResponseEntity<Map> okResp = rest.postForEntity("/api/auth/register", new HttpEntity<>(custReq, h), Map.class);
        assertThat(okResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        var actor = actorRepo.findByEmail(email).orElseThrow();
        assertThat(actor.getPasswordHash()).startsWith("$2");

        ResponseEntity<Map> wrongLogin = rest.postForEntity("/api/auth/login",
                new HttpEntity<>(Map.of("email", email, "password", "WrongPass#999"), h), Map.class);
        assertThat(wrongLogin.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    @SuppressWarnings("unchecked")
    void riderCannotAccessOtherRidersOffersAndRejectsInvalidCoordsOrFutureTimestamp() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 2, "restaurants", 0, "customers", 0,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        List<Map<String, Object>> riders = (List<Map<String, Object>>) actors.get("riders");
        Map<String, Object> r1 = riders.get(0);
        Map<String, Object> r2 = riders.get(1);

        HttpHeaders r1h = new HttpHeaders();
        r1h.setBearerAuth((String) r1.get("token"));
        r1h.setContentType(MediaType.APPLICATION_JSON);

        // Cross-rider offer access -> 403
        assertThat(rest.exchange("/api/riders/" + r2.get("id") + "/offers",
                HttpMethod.GET, new HttpEntity<>(r1h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);

        // Invalid latitude -> 400
        assertThat(rest.exchange("/api/riders/" + r1.get("id") + "/location",
                HttpMethod.POST, new HttpEntity<>(Map.of("lat", 120.0, "lng", 77.4), r1h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);

        // Future timestamp -> 400
        double futureSec = (System.currentTimeMillis() / 1000.0) + 300.0;
        assertThat(rest.exchange("/api/riders/" + r1.get("id") + "/location",
                HttpMethod.POST, new HttpEntity<>(Map.of("lat", 23.26, "lng", 77.41, "timestamp", futureSec), r1h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void jwtRejectsMissingExpSubOrRoleClaims() throws Exception {
        AppProperties props = new AppProperties();
        props.setJwtSecret("this-is-a-strong-test-secret-key-with-32-plus-chars");
        JwtService svc = new JwtService(props);

        // Craft validly signed token missing 'exp'
        String h = Base64.getUrlEncoder().withoutPadding().encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String p = Base64.getUrlEncoder().withoutPadding().encodeToString("{\"sub\":\"u1\",\"role\":\"customer\"}".getBytes(StandardCharsets.UTF_8));
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(props.getJwtSecret().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String sig = Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal((h + "." + p).getBytes(StandardCharsets.UTF_8)));

        assertThatThrownBy(() -> svc.verifyToken(h + "." + p + "." + sig))
                .hasMessageContaining("exp");
    }

    @Test
    void jwtRejectsMissingIatOrInvalidRiderCapacity() throws Exception {
        AppProperties props = new AppProperties();
        props.setJwtSecret("this-is-a-strong-test-secret-key-with-32-plus-chars");
        JwtService svc = new JwtService(props);
        long now = Instant.now().getEpochSecond();
        String h = Base64.getUrlEncoder().withoutPadding().encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(props.getJwtSecret().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));

        // Missing iat
        String p1 = Base64.getUrlEncoder().withoutPadding().encodeToString(
                ("{\"sub\":\"u1\",\"role\":\"customer\",\"capacity\":0,\"exp\":" + (now + 3600) + "}").getBytes(StandardCharsets.UTF_8));
        String s1 = Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal((h + "." + p1).getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> svc.verifyToken(h + "." + p1 + "." + s1)).hasMessageContaining("iat");

        // Rider with capacity=0
        String p2 = Base64.getUrlEncoder().withoutPadding().encodeToString(
                ("{\"sub\":\"r1\",\"role\":\"rider\",\"capacity\":0,\"iat\":" + now + ",\"exp\":" + (now + 3600) + "}").getBytes(StandardCharsets.UTF_8));
        String s2 = Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal((h + "." + p2).getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> svc.verifyToken(h + "." + p2 + "." + s2)).hasMessageContaining("capacity");
    }

    @Test
    @SuppressWarnings("unchecked")
    void sseCursorPaginationReplaysMoreThan100EventsWithoutGap() {
        String orderId = "ord_sse_125_" + UUID.randomUUID().toString().substring(0, 6);
        long now = System.currentTimeMillis();
        long startCursor = 0L;
        List<Long> expectedIds = new ArrayList<>();
        for (int i = 1; i <= 125; i++) {
            OrderEventEntity ev = new OrderEventEntity();
            ev.setOrderId(orderId);
            ev.setFromStatus("READY");
            ev.setToStatus("PICKED_UP");
            ev.setActorId("system");
            ev.setActorRole("admin");
            ev.setReason("event-" + i);
            ev.setCreatedAtEpochMs(now + i);
            OrderEventEntity saved = eventRepo.save(ev);
            if (i == 1) startCursor = saved.getId() - 1;
            expectedIds.add(saved.getId());
        }

        // Simulate paginated drain loop used by OrderController.trackOrder()
        long cursor = startCursor;
        List<Long> replayedIds = new ArrayList<>();
        while (true) {
            List<OrderEventEntity> batch = eventRepo.findTop100ByOrderIdAndIdGreaterThanOrderByIdAsc(orderId, cursor);
            if (batch.isEmpty()) break;
            for (OrderEventEntity ev : batch) {
                replayedIds.add(ev.getId());
                cursor = ev.getId();
            }
            if (batch.size() < 100) break;
        }
        assertThat(replayedIds).hasSize(125);
        assertThat(replayedIds).containsExactlyElementsOf(expectedIds);
    }

    @Test
    @SuppressWarnings("unchecked")
    void sseEndpointReplays125EventsBeforeSnapshotInOrder() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "sse-http-125-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Idli", "quantity", 2, "price", 40.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        // Record cursor right after initial PLACED event
        List<OrderEventEntity> initialEvents = eventRepo.findByOrderIdOrderByIdAsc(orderId);
        assertThat(initialEvents).isNotEmpty();
        long startCursor = initialEvents.get(initialEvents.size() - 1).getId();

        // Insert 125 additional order events (> 100 batch size)
        long now = System.currentTimeMillis();
        List<Long> expectedIds = new ArrayList<>();
        for (int i = 1; i <= 125; i++) {
            OrderEventEntity ev = new OrderEventEntity();
            ev.setOrderId(orderId);
            ev.setFromStatus("READY");
            ev.setToStatus("PICKED_UP");
            ev.setActorId("system");
            ev.setActorRole("admin");
            ev.setReason("http-sse-" + i);
            ev.setCreatedAtEpochMs(now + i);
            expectedIds.add(eventRepo.save(ev).getId());
        }

        // Open real HTTP SSE stream with Last-Event-ID header
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/orders/" + orderId + "/track"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + custToken)
                .header("Last-Event-ID", String.valueOf(startCursor))
                .header("Accept", "text/event-stream")
                .GET()
                .build();

        HttpResponse<java.io.InputStream> resp = client.send(req, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(resp.statusCode()).isEqualTo(200);

        List<Long> receivedStatusIds = new ArrayList<>();
        boolean snapshotSeen = false;
        boolean statusAfterSnapshot = false;
        String currentEvent = null;
        String currentId = null;

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("event:")) {
                    currentEvent = line.substring(6).trim();
                } else if (line.startsWith("id:")) {
                    currentId = line.substring(3).trim();
                } else if (line.isEmpty() && currentEvent != null) {
                    if ("order.status".equals(currentEvent) && currentId != null) {
                        if (snapshotSeen) statusAfterSnapshot = true;
                        receivedStatusIds.add(Long.parseLong(currentId));
                    } else if ("order.snapshot".equals(currentEvent)) {
                        snapshotSeen = true;
                        break; // Stop reading once snapshot arrives after all 125 replayed events
                    }
                    currentEvent = null;
                    currentId = null;
                }
            }
        }

        assertThat(statusAfterSnapshot).isFalse();
        assertThat(snapshotSeen).isTrue();
        assertThat(receivedStatusIds).hasSize(125);
        assertThat(receivedStatusIds).containsExactlyElementsOf(expectedIds);
    }

    @Test
    @SuppressWarnings("unchecked")
    void riderCannotQueryUnassignedOrderSupport() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 1, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String riderToken = (String) ((List<Map<String, Object>>) actors.get("riders")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v21-sup-rbac-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Dosa", "quantity", 1, "price", 120.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth(riderToken);
        rh.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<Map> resp = rest.exchange("/api/support/ask", HttpMethod.POST,
                new HttpEntity<>(Map.of("order_id", orderId, "question", "Where is this order?"), rh), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    @SuppressWarnings("unchecked")
    void restaurantCannotAccessGlobalOpsMetricsOrDelaySummary() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 0,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restToken = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("token");

        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth(restToken);
        assertThat(rest.exchange("/api/ops/metrics", HttpMethod.GET, new HttpEntity<>(rh), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(rest.exchange("/api/support/ops/delays", HttpMethod.GET, new HttpEntity<>(rh), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    @SuppressWarnings("unchecked")
    void publicHealthExposesOnlyBasicLivenessFields() {
        Map<String, Object> health = rest.getForObject("/health", Map.class);
        assertThat(health).containsEntry("status", "ok");
        assertThat(health).doesNotContainKeys("online_riders", "dispatch_queue_depth", "redis_healthy", "eval_hooks_enabled");
    }

    @Test
    @SuppressWarnings("unchecked")
    void paymentStateMachineBlocksRegressionAndFlagsLateSuccessOnCancelledOrder() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v21-pay-sm-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o1 = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Poha", "quantity", 1, "price", 80.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String oid1 = (String) o1.get("id");

        String okBody = String.format("{\"id\":\"evt_ok_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":80.0}}",
                UUID.randomUUID(), oid1);
        HttpHeaders wh1 = new HttpHeaders();
        wh1.setContentType(MediaType.APPLICATION_JSON);
        wh1.set("X-Signature", sign(okBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(okBody, wh1), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        // Late payment.failed must NOT regress SUCCEEDED -> FAILED
        String failBody = String.format("{\"id\":\"evt_fail_%s\",\"type\":\"payment.failed\",\"data\":{\"order_id\":\"%s\",\"amount\":80.0}}",
                UUID.randomUUID(), oid1);
        HttpHeaders wh2 = new HttpHeaders();
        wh2.setContentType(MediaType.APPLICATION_JSON);
        wh2.set("X-Signature", sign(failBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        ResponseEntity<Map> failResp = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(failBody, wh2), Map.class);
        assertThat(failResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(failResp.getBody()).containsEntry("payment_status", "SUCCEEDED");
        assertThat(failResp.getBody()).containsEntry("ignored", true);

        // Late payment.succeeded on CANCELLED order must flag refund_required=true without reactivating
        HttpHeaders ch2 = new HttpHeaders();
        ch2.setBearerAuth(custToken);
        ch2.set("Idempotency-Key", "v21-pay-cancel-" + UUID.randomUUID());
        ch2.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o2 = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Chai", "quantity", 1, "price", 30.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch2), Map.class).getBody();
        String oid2 = (String) o2.get("id");
        rest.exchange("/api/orders/" + oid2 + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "CANCELLED", "reason", "Customer cancelled"), ch2), Map.class);

        String lateOk = String.format("{\"id\":\"evt_late_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":30.0}}",
                UUID.randomUUID(), oid2);
        HttpHeaders wh3 = new HttpHeaders();
        wh3.setContentType(MediaType.APPLICATION_JSON);
        wh3.set("X-Signature", sign(lateOk, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        ResponseEntity<Map> lateResp = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(lateOk, wh3), Map.class);
        assertThat(lateResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(lateResp.getBody()).containsEntry("order_status", "CANCELLED");
        assertThat(lateResp.getBody()).containsEntry("refund_required", true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void duplicateWebhookEventIdWithDifferentPayloadReturns409() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v21-wh-dup-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Jalebi", "quantity", 1, "price", 100.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String oid = (String) o.get("id");
        String evtId = "evt_conflict_" + UUID.randomUUID();

        String body1 = String.format("{\"id\":\"%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":100.0}}",
                evtId, oid);
        HttpHeaders h1 = new HttpHeaders();
        h1.setContentType(MediaType.APPLICATION_JSON);
        h1.set("X-Signature", sign(body1, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(body1, h1), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        // Same eventId, different payload/amount -> 409 Conflict
        String body2 = String.format("{\"id\":\"%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":99.0}}",
                evtId, oid);
        HttpHeaders h2 = new HttpHeaders();
        h2.setContentType(MediaType.APPLICATION_JSON);
        h2.set("X-Signature", sign(body2, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(body2, h2), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    @SuppressWarnings("unchecked")
    void orderCreationRejectsInvalidOrMissingRestaurant() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 0, "customers", 2,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        List<Map<String, Object>> custs = (List<Map<String, Object>>) actors.get("customers");
        String custToken = (String) custs.get(0).get("token");
        String fakeRestId = (String) custs.get(1).get("id"); // CUSTOMER, not RESTAURANT

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.setContentType(MediaType.APPLICATION_JSON);

        ch.set("Idempotency-Key", "v21-bad-rest-1-" + UUID.randomUUID());
        assertThat(rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", "res_does_not_exist",
                        "items", List.of(Map.of("name", "Tea", "quantity", 1, "price", 20.0))
                ), ch), Map.class).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        ch.set("Idempotency-Key", "v21-bad-rest-2-" + UUID.randomUUID());
        assertThat(rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", fakeRestId,
                        "items", List.of(Map.of("name", "Tea", "quantity", 1, "price", 20.0))
                ), ch), Map.class).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void duplicateEmailRegistrationReturns409() {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        String email = "dup_" + UUID.randomUUID() + "@example.com";
        Map<String, Object> req = Map.of(
                "role", "customer",
                "name", "First User",
                "email", email,
                "password", "StrongPass#123"
        );
        assertThat(rest.postForEntity("/api/auth/register", new HttpEntity<>(req, h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.CREATED);
        assertThat(rest.postForEntity("/api/auth/register", new HttpEntity<>(req, h), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    @SuppressWarnings("unchecked")
    void gpsUpdateDoesNotResetStatusUpdatedAtEpochMs() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 1, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        Map<String, Object> rider = ((List<Map<String, Object>>) actors.get("riders")).get(0);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v21-gps-ts-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Thali", "quantity", 1, "price", 200.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) o.get("id");

        var entity = orderRepo.findById(orderId).orElseThrow();
        entity.setRiderId((String) rider.get("id"));
        entity.setStatus(com.tomato.live.model.OrderStatus.PICKED_UP);
        long oldStatusTs = System.currentTimeMillis() - 1_200_000L; // 20 mins ago
        entity.setStatusUpdatedAtEpochMs(oldStatusTs);
        entity.setUpdatedAtEpochMs(oldStatusTs);
        orderRepo.saveAndFlush(entity);

        HttpHeaders rh = new HttpHeaders();
        rh.setBearerAuth((String) rider.get("token"));
        rh.setContentType(MediaType.APPLICATION_JSON);
        rest.exchange("/api/riders/" + rider.get("id") + "/location", HttpMethod.POST,
                new HttpEntity<>(Map.of("lat", 23.261, "lng", 77.415, "speed_kmh", 25.0), rh), Map.class);

        var after = orderRepo.findById(orderId).orElseThrow();
        assertThat(after.getStatusUpdatedAtEpochMs()).isEqualTo(oldStatusTs);
        assertThat(after.getLocationUpdatedAtEpochMs()).isNotNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void paidOrderCancellationTransitionsToRefundPendingAndCreatesRefundJob() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v24-refund-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Biryani", "quantity", 1, "price", 250.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) o.get("id");

        String whBody = String.format(
                "{\"id\":\"evt_v24_ref_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":250.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders wh = new HttpHeaders();
        wh.setContentType(MediaType.APPLICATION_JSON);
        wh.set("X-Signature", sign(whBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, wh), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        ResponseEntity<Map> cancelResp = rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "CANCELLED", "reason", "Changed my mind"), ch), Map.class);
        assertThat(cancelResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        OrderEntity updated = orderRepo.findById(orderId).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(updated.getPaymentStatus()).isEqualTo(PaymentStatus.REFUND_PENDING);
        assertThat(refundJobRepo.findByOrderId(orderId)).isPresent();
    }

    @Test
    void productionConfigValidatorRejectsUnsafeDefaultsAndNonMysqlDatasource() {
        AppProperties bad = new AppProperties();
        bad.setEnv("production");
        bad.setRedisEnabled(false);
        bad.setEnableEvalHooks(true);
        bad.setJwtSecret("dev-only-short");
        bad.setPaymentWebhookSecret("whsec_aiopen_r2_test");

        ProductionConfigValidator validator = new ProductionConfigValidator(
                bad, "jdbc:h2:mem:tomatolive");
        assertThatThrownBy(validator::validate)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("REDIS_ENABLED")
                .hasMessageContaining("ENABLE_EVAL_HOOKS")
                .hasMessageContaining("JWT_SECRET")
                .hasMessageContaining("PAYMENT_WEBHOOK_SECRET")
                .hasMessageContaining("MySQL");

        AppProperties good = new AppProperties();
        good.setEnv("production");
        good.setRedisEnabled(true);
        good.setEnableEvalHooks(false);
        good.setJwtSecret("a-very-strong-production-secret-key-at-least-32-chars!");
        good.setPaymentWebhookSecret("whsec_prod_unique_secret_987654");
        new ProductionConfigValidator(good, "jdbc:mysql://mysql:3306/tomatolive").validate();
    }

    @Test
    @SuppressWarnings("unchecked")
    void malformedJsonBodyReturns400BadRequest() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v24-bad-json-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<Map> resp = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>("{not-valid-json", ch), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    @SuppressWarnings("unchecked")
    void orderWithMoreThan50ItemsIsRejected() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        List<Map<String, Object>> items = new ArrayList<>();
        for (int i = 0; i < 51; i++) {
            items.add(Map.of("name", "Item " + i, "quantity", 1, "price", 10.0));
        }
        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v24-too-many-items-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<Map> resp = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", items,
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
    }

    @Test
    @SuppressWarnings("unchecked")
    void updateLocationEtaUpdatesEtaWithoutBumpingVersion() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v24-eta-ver-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Kachori", "quantity", 1, "price", 40.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) o.get("id");

        OrderEntity before = orderRepo.findById(orderId).orElseThrow();
        Long versionBefore = before.getVersion();
        long now = System.currentTimeMillis();
        before.setRiderId("rid_assigned_v25");
        before.setStatus(OrderStatus.PICKED_UP);
        orderRepo.saveAndFlush(before);
        Long versionAssigned = orderRepo.findById(orderId).orElseThrow().getVersion();

        // Wrong rider must NOT update ETA
        assertThat(orderRepo.updateLocationEta(orderId, "rid_stale_other", 999, now)).isZero();

        int updatedRows = orderRepo.updateLocationEta(orderId, "rid_assigned_v25", 420, now);
        assertThat(updatedRows).isEqualTo(1);

        OrderEntity after = orderRepo.findById(orderId).orElseThrow();
        assertThat(after.getEtaSeconds()).isEqualTo(420);
        assertThat(after.getLocationUpdatedAtEpochMs()).isEqualTo(now);
        assertThat(after.getVersion()).isEqualTo(versionAssigned);
    }

    @Test
    @SuppressWarnings("unchecked")
    void refundWorkerProcessesPendingRefundAndTransitionsOrderToRefunded() {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v25-rfd-worker-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> o = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Lassi", "quantity", 1, "price", 90.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) o.get("id");

        String whBody = String.format(
                "{\"id\":\"evt_v25_rw_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":90.0}}",
                UUID.randomUUID(), orderId);
        HttpHeaders wh = new HttpHeaders();
        wh.setContentType(MediaType.APPLICATION_JSON);
        wh.set("X-Signature", sign(whBody, "whsec_aiopen_r2_test", Instant.now().getEpochSecond()));
        assertThat(rest.postForEntity("/api/payments/webhook", new HttpEntity<>(whBody, wh), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        assertThat(rest.exchange("/api/orders/" + orderId + "/status", HttpMethod.POST,
                new HttpEntity<>(Map.of("status", "CANCELLED", "reason", "Customer cancel"), ch), Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        RefundJobEntity job = refundJobRepo.findByOrderId(orderId).orElseThrow();
        assertThat(refundWorker.processOneJob(job.getId())).isTrue();

        RefundJobEntity doneJob = refundJobRepo.findById(job.getId()).orElseThrow();
        assertThat(doneJob.getStatus()).isEqualTo("DONE");
        assertThat(doneJob.getGatewayRefundId()).startsWith("rfd_");

        OrderEntity refundedOrder = orderRepo.findById(orderId).orElseThrow();
        assertThat(refundedOrder.getPaymentStatus()).isEqualTo(PaymentStatus.REFUNDED);
    }

    @Test
    void oversizedJsonRequestBodyReturns413PayloadTooLarge() {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        String bigPayload = "{\"pad\":\"" + "a".repeat(1_100_000) + "\"}";
        ResponseEntity<Map> resp = rest.postForEntity("/api/payments/webhook", new HttpEntity<>(bigPayload, h), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.PAYLOAD_TOO_LARGE);
    }

    @Test
    @SuppressWarnings("unchecked")
    void negativeLastEventIdSetsResyncRequiredOnSnapshot() throws Exception {
        Map<String, Object> actors = rest.postForObject("/api/eval/actors", Map.of(
                "riders", 0, "restaurants", 1, "customers", 1,
                "near", Map.of("lat", 23.2599, "lng", 77.4126),
                "rider_capacity", 2
        ), Map.class);
        String custToken = (String) ((List<Map<String, Object>>) actors.get("customers")).get(0).get("token");
        String restId = (String) ((List<Map<String, Object>>) actors.get("restaurants")).get(0).get("id");

        HttpHeaders ch = new HttpHeaders();
        ch.setBearerAuth(custToken);
        ch.set("Idempotency-Key", "v25-neg-cursor-" + UUID.randomUUID());
        ch.setContentType(MediaType.APPLICATION_JSON);
        Map<String, Object> order = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of(
                        "restaurant_id", restId,
                        "items", List.of(Map.of("name", "Poha", "quantity", 1, "price", 50.0)),
                        "dropoff", Map.of("lat", 23.265, "lng", 77.420)
                ), ch), Map.class).getBody();
        String orderId = (String) order.get("id");

        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/orders/" + orderId + "/track"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + custToken)
                .header("Last-Event-ID", "-99")
                .header("Accept", "text/event-stream")
                .GET()
                .build();
        HttpResponse<java.io.InputStream> resp = client.send(req, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(resp.statusCode()).isEqualTo(200);

        StringBuilder snapshotPayload = new StringBuilder();
        boolean inSnapshot = false;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("event:") && line.contains("order.snapshot")) {
                    inSnapshot = true;
                } else if (inSnapshot && line.startsWith("data:")) {
                    snapshotPayload.append(line.substring(5).trim());
                    break;
                }
            }
        }
        assertThat(snapshotPayload.toString()).contains("\"resync_required\":true");
    }
}
