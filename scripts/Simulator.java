import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Standalone Java 17 Simulator (v24):
 * - Continuous moving rider GPS updates every 5 seconds.
 * - Separately validates HTTP status codes for order creation, payment webhook, ACCEPTED, and READY.
 * - Tracks payment_success_rate, ready_success_rate, ready_to_accept_latency_ms (alias: dispatch_latency_ms),
 *   offer_expiry_count, unassigned_orders, api_failure_count (including unexpected offer-accept failures),
 *   and rider_gps_updates.
 * - Asserts max_rider_load <= rider_capacity, double_assignments == 0, and minimum expected GPS updates;
 *   exits non-zero on assertion failure.
 * - Properly shuts down all executor pools in finally.
 *
 * Usage:
 *   java scripts/Simulator.java http://localhost:8080 100 200
 */
public class Simulator {
    private static final String WEBHOOK_SECRET = System.getenv().getOrDefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test");

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://localhost:8080";
        int numRiders = args.length > 1 ? Integer.parseInt(args[1]) : 100;
        int numOrders = args.length > 2 ? Integer.parseInt(args[2]) : 200;

        ExecutorService httpExecutor = Executors.newFixedThreadPool(24);
        ExecutorService orderPool = Executors.newFixedThreadPool(16);
        ScheduledExecutorService gpsScheduler = Executors.newSingleThreadScheduledExecutor();
        HttpClient client = HttpClient.newBuilder().executor(httpExecutor).build();

        long start = System.currentTimeMillis();
        AtomicInteger ordersCreated = new AtomicInteger();
        AtomicInteger paymentSucceeded = new AtomicInteger();
        AtomicInteger acceptedSucceeded = new AtomicInteger();
        AtomicInteger readySucceeded = new AtomicInteger();
        AtomicInteger apiFailures = new AtomicInteger();
        AtomicInteger gpsUpdates = new AtomicInteger();
        AtomicInteger offerExpiryCount = new AtomicInteger();
        AtomicLong totalDispatchLatencyMs = new AtomicLong();
        AtomicInteger latencySamples = new AtomicInteger();
        ConcurrentHashMap<String, Long> readyTimestamps = new ConcurrentHashMap<>();

        try {
            // 1. Seed actors via /api/eval/actors
            String seedBody = String.format(
                    "{\"riders\":%d,\"restaurants\":%d,\"customers\":%d,\"near\":{\"lat\":23.2599,\"lng\":77.4126},\"rider_capacity\":2}",
                    numRiders, Math.max(5, Math.min(100, numOrders / 20)), Math.max(20, Math.min(500, numOrders / 5)));
            HttpResponse<String> seedResp = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/eval/actors"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(seedBody))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());

            if (seedResp.statusCode() != 200) {
                throw new RuntimeException("Seed failed: " + seedResp.statusCode() + " " + seedResp.body());
            }

            List<String[]> riders = extractPairs(seedResp.body(), "\"id\":\"(rid_[^\"]+)\",\"token\":\"([^\"]+)\"");
            List<String[]> restaurants = extractPairs(seedResp.body(), "\"id\":\"(res_[^\"]+)\",\"token\":\"([^\"]+)\"");
            List<String[]> customers = extractPairs(seedResp.body(), "\"id\":\"(cus_[^\"]+)\",\"token\":\"([^\"]+)\"");

            Random rng = new Random(2026);
            double[][] riderCoords = new double[riders.size()][2];
            for (int i = 0; i < riders.size(); i++) {
                riderCoords[i][0] = 23.2599 + (rng.nextDouble() - 0.5) * 0.04;
                riderCoords[i][1] = 77.4126 + (rng.nextDouble() - 0.5) * 0.04;
            }

            // 2. Push initial GPS pings and start continuous 5s moving GPS loop
            Runnable pushMovingGps = () -> {
                List<CompletableFuture<?>> pings = new ArrayList<>();
                for (int i = 0; i < riders.size(); i++) {
                    String[] r = riders.get(i);
                    riderCoords[i][0] += (rng.nextDouble() - 0.5) * 0.002;
                    riderCoords[i][1] += (rng.nextDouble() - 0.5) * 0.002;
                    String body = String.format(
                            "{\"lat\":%.6f,\"lng\":%.6f,\"speed_kmh\":26.0,\"timestamp\":%.3f}",
                            riderCoords[i][0], riderCoords[i][1], System.currentTimeMillis() / 1000.0);
                    pings.add(client.sendAsync(
                                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/riders/" + r[0] + "/location"))
                                            .header("Content-Type", "application/json")
                                            .header("Authorization", "Bearer " + r[1])
                                            .POST(HttpRequest.BodyPublishers.ofString(body))
                                            .build(),
                                    HttpResponse.BodyHandlers.ofString())
                            .thenAccept(resp -> {
                                if (resp.statusCode() == 200) {
                                    gpsUpdates.incrementAndGet();
                                } else {
                                    apiFailures.incrementAndGet();
                                }
                            })
                            .exceptionally(ex -> {
                                apiFailures.incrementAndGet();
                                return null;
                            }));
                }
                CompletableFuture.allOf(pings.toArray(new CompletableFuture[0])).join();
            };
            pushMovingGps.run();
            gpsScheduler.scheduleAtFixedRate(pushMovingGps, 5, 5, TimeUnit.SECONDS);

            // 3. Create, pay (signed HMAC webhook), accept, and mark READY with strict status checks
            List<Future<Void>> futures = new ArrayList<>();
            for (int i = 0; i < numOrders; i++) {
                final int idx = i;
                futures.add(orderPool.submit(() -> {
                    String[] cust = customers.get(idx % customers.size());
                    String[] rest = restaurants.get(idx % restaurants.size());
                    double dLat = 23.2599 + (rng.nextDouble() - 0.5) * 0.04;
                    double dLng = 77.4126 + (rng.nextDouble() - 0.5) * 0.04;
                    String orderBody = String.format(
                            "{\"restaurant_id\":\"%s\",\"items\":[{\"name\":\"Paneer Roll\",\"quantity\":1,\"price\":199.0}],\"dropoff\":{\"lat\":%.6f,\"lng\":%.6f}}",
                            rest[0], dLat, dLng);

                    HttpResponse<String> oc = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/orders"))
                                    .header("Content-Type", "application/json")
                                    .header("Authorization", "Bearer " + cust[1])
                                    .header("Idempotency-Key", "sim-" + UUID.randomUUID())
                                    .POST(HttpRequest.BodyPublishers.ofString(orderBody))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (oc.statusCode() != 201 && oc.statusCode() != 200) {
                        apiFailures.incrementAndGet();
                        return null;
                    }
                    String orderId = extractOne(oc.body(), "\"id\":\"(ord_[^\"]+)\"");
                    if (orderId == null) {
                        apiFailures.incrementAndGet();
                        return null;
                    }
                    ordersCreated.incrementAndGet();

                    // Payment webhook
                    String whBody = String.format(
                            "{\"id\":\"evt_%s\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"%s\",\"amount\":199.0}}",
                            UUID.randomUUID(), orderId);
                    String sig = signWebhook(whBody.getBytes(StandardCharsets.UTF_8));
                    HttpResponse<String> whResp = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/payments/webhook"))
                                    .header("Content-Type", "application/json")
                                    .header("X-Signature", sig)
                                    .POST(HttpRequest.BodyPublishers.ofString(whBody))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (whResp.statusCode() != 200) {
                        apiFailures.incrementAndGet();
                        return null;
                    }
                    paymentSucceeded.incrementAndGet();

                    // ACCEPTED
                    HttpResponse<String> accResp = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/orders/" + orderId + "/status"))
                                    .header("Content-Type", "application/json")
                                    .header("Authorization", "Bearer " + rest[1])
                                    .POST(HttpRequest.BodyPublishers.ofString("{\"status\":\"ACCEPTED\"}"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (accResp.statusCode() != 200) {
                        apiFailures.incrementAndGet();
                        return null;
                    }
                    acceptedSucceeded.incrementAndGet();

                    // READY
                    HttpResponse<String> readyResp = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/orders/" + orderId + "/status"))
                                    .header("Content-Type", "application/json")
                                    .header("Authorization", "Bearer " + rest[1])
                                    .POST(HttpRequest.BodyPublishers.ofString("{\"status\":\"READY\"}"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (readyResp.statusCode() != 200) {
                        apiFailures.incrementAndGet();
                        return null;
                    }
                    readySucceeded.incrementAndGet();
                    readyTimestamps.put(orderId, System.currentTimeMillis());
                    return null;
                }));
            }
            for (Future<Void> f : futures) {
                f.get();
            }

            // 4. Poll offers and accept atomically
            Set<String> assignedOrders = ConcurrentHashMap.newKeySet();
            ConcurrentHashMap<String, Integer> riderLoads = new ConcurrentHashMap<>();
            int doubleAssignments = 0;

            for (int round = 0; round < 15; round++) {
                Thread.sleep(400);
                for (String[] r : riders) {
                    HttpResponse<String> ofr = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/riders/" + r[0] + "/offers"))
                                    .header("Authorization", "Bearer " + r[1])
                                    .GET().build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (ofr.statusCode() != 200) {
                        apiFailures.incrementAndGet();
                        continue;
                    }
                    List<String[]> pairs = extractPairs(ofr.body(), "\"offer_id\":\"(ofr_[^\"]+)\",\"order_id\":\"(ord_[^\"]+)\"");
                    for (String[] p : pairs) {
                        HttpResponse<String> acc = client.send(
                                HttpRequest.newBuilder(URI.create(baseUrl + "/api/riders/" + r[0] + "/offers/" + p[0] + "/accept"))
                                        .header("Authorization", "Bearer " + r[1])
                                        .POST(HttpRequest.BodyPublishers.noBody()).build(),
                                HttpResponse.BodyHandlers.ofString());
                        if (acc.statusCode() == 200) {
                            if (!assignedOrders.add(p[1])) doubleAssignments++;
                            riderLoads.merge(r[0], 1, Integer::sum);
                            Long readyAt = readyTimestamps.get(p[1]);
                            if (readyAt != null) {
                                totalDispatchLatencyMs.addAndGet(Math.max(0L, System.currentTimeMillis() - readyAt));
                                latencySamples.incrementAndGet();
                            }
                        } else if (acc.statusCode() == 409 && acc.body().contains("OFFER_EXPIRED")) {
                            offerExpiryCount.incrementAndGet();
                        } else {
                            apiFailures.incrementAndGet();
                        }
                    }
                }
                if (assignedOrders.size() >= Math.min(readySucceeded.get(), numRiders * 2)) break;
            }

            int created = ordersCreated.get();
            int paid = paymentSucceeded.get();
            int ready = readySucceeded.get();
            int assigned = assignedOrders.size();
            int unassigned = Math.max(0, ready - assigned);
            double paymentSuccessRate = created > 0 ? (paid * 100.0 / created) : 0.0;
            double readySuccessRate = paid > 0 ? (ready * 100.0 / paid) : 0.0;
            double avgDispatchLatencyMs = latencySamples.get() > 0
                    ? (totalDispatchLatencyMs.get() * 1.0 / latencySamples.get()) : 0.0;
            int maxLoad = riderLoads.values().stream().mapToInt(Integer::intValue).max().orElse(0);
            double elapsed = (System.currentTimeMillis() - start) / 1000.0;

            int riderCapacity = 2;
            boolean assertionsPassed = doubleAssignments == 0
                    && maxLoad <= riderCapacity
                    && gpsUpdates.get() >= numRiders;
            System.out.printf(
                    "{\"orders_created\":%d,\"riders\":%d,\"payment_success_rate\":%.2f,\"ready_success_rate\":%.2f,"
                    + "\"orders_assigned\":%d,\"unassigned_orders\":%d,\"double_assignments\":%d,\"max_rider_load\":%d,"
                    + "\"rider_capacity\":%d,\"dispatch_latency_ms\":%.1f,\"ready_to_accept_latency_ms\":%.1f,"
                    + "\"offer_expiry_count\":%d,\"api_failure_count\":%d,"
                    + "\"rider_gps_updates\":%d,\"assertions_passed\":%s,\"elapsed_seconds\":%.2f}%n",
                    created, numRiders, paymentSuccessRate, readySuccessRate,
                    assigned, unassigned, doubleAssignments, maxLoad,
                    riderCapacity, avgDispatchLatencyMs, avgDispatchLatencyMs,
                    offerExpiryCount.get(), apiFailures.get(),
                    gpsUpdates.get(), assertionsPassed, elapsed);
            if (!assertionsPassed) {
                System.err.println("SIMULATION ASSERTION FAILED: doubleAssignments=" + doubleAssignments
                        + ", maxLoad=" + maxLoad + " (capacity=" + riderCapacity + ")"
                        + ", gpsUpdates=" + gpsUpdates.get() + " (min=" + numRiders + ")");
                System.exit(1);
            }
        } finally {
            gpsScheduler.shutdownNow();
            orderPool.shutdownNow();
            httpExecutor.shutdownNow();
        }
    }

    private static String signWebhook(byte[] rawBody) throws Exception {
        long t = Instant.now().getEpochSecond();
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(WEBHOOK_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        mac.update((t + ".").getBytes(StandardCharsets.UTF_8));
        return "t=" + t + ",v1=" + HexFormat.of().formatHex(mac.doFinal(rawBody));
    }

    private static List<String[]> extractPairs(String json, String regex) {
        List<String[]> out = new ArrayList<>();
        Matcher m = Pattern.compile(regex).matcher(json);
        while (m.find()) out.add(new String[]{m.group(1), m.group(2)});
        return out;
    }

    private static String extractOne(String json, String regex) {
        Matcher m = Pattern.compile(regex).matcher(json);
        return m.find() ? m.group(1) : null;
    }
}
