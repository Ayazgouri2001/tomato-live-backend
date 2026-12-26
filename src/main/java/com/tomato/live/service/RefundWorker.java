package com.tomato.live.service;

import com.tomato.live.model.OrderEntity;
import com.tomato.live.model.PaymentStatus;
import com.tomato.live.model.RefundJobEntity;
import com.tomato.live.repo.OrderRepository;
import com.tomato.live.repo.RefundJobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Durable refund outbox worker (v25):
 * - Periodically claims due PENDING refund jobs using atomic CAS updates.
 * - Recovers stale PROCESSING locks (> 60s old).
 * - Uses deterministic idempotency key `refund:<orderId>` when invoking the refund gateway adapter.
 * - Retries transient failures with exponential backoff (2^attempts * 1000ms, capped at 60s),
 *   moving jobs to DEAD_LETTER once attempts >= max_attempts.
 * - On success, marks refund_jobs DONE and transitions orders.payment_status -> REFUNDED.
 */
@Component
public class RefundWorker {
    private static final Logger log = LoggerFactory.getLogger(RefundWorker.class);
    private static final long STALE_LOCK_MS = 60_000L;
    private static final long MAX_BACKOFF_MS = 60_000L;

    private final String workerId = "refund-worker-" + UUID.randomUUID().toString().substring(0, 8);
    private final RefundJobRepository refundJobRepo;
    private final OrderRepository orderRepo;
    private final RealtimeService realtime;
    private final TransactionTemplate txNew;

    public RefundWorker(
            RefundJobRepository refundJobRepo,
            OrderRepository orderRepo,
            RealtimeService realtime,
            PlatformTransactionManager txManager
    ) {
        this.refundJobRepo = refundJobRepo;
        this.orderRepo = orderRepo;
        this.realtime = realtime;
        this.txNew = new TransactionTemplate(txManager);
        this.txNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Scheduled(fixedDelay = 2000)
    public void pollAndProcess() {
        long now = System.currentTimeMillis();
        try {
            int recovered = Boolean.TRUE.equals(txNew.execute(status -> {
                int n = refundJobRepo.releaseStuckJobs(now - STALE_LOCK_MS, now);
                return n > 0;
            })) ? 1 : 0;
            if (recovered > 0) {
                log.warn("Recovered stale PROCESSING refund jobs on worker {}", workerId);
            }

            List<RefundJobEntity> due = refundJobRepo
                    .findTop20ByStatusAndNextAttemptAtEpochMsLessThanEqualOrderByNextAttemptAtEpochMsAsc("PENDING", now);
            for (RefundJobEntity candidate : due) {
                processOneJob(candidate.getId());
            }
        } catch (Exception e) {
            log.warn("RefundWorker poll loop error on {}: {}", workerId, e.getMessage());
        }
    }

    public boolean processOneJob(Long jobId) {
        long claimNow = System.currentTimeMillis();
        RefundJobEntity claimed = txNew.execute(status -> {
            int updated = refundJobRepo.tryClaimJob(jobId, workerId, claimNow);
            if (updated != 1) return null;
            return refundJobRepo.findById(jobId).orElse(null);
        });
        if (claimed == null) return false;

        try {
            String idempotencyKey = "refund:" + claimed.getOrderId();
            String gatewayRefundId = executeRefundGateway(claimed, idempotencyKey);

            long doneNow = System.currentTimeMillis();
            txNew.executeWithoutResult(status -> {
                RefundJobEntity job = refundJobRepo.findById(jobId).orElse(null);
                if (job == null) return;
                job.setStatus("DONE");
                job.setGatewayRefundId(gatewayRefundId);
                job.setLockedBy(null);
                job.setLockedAtEpochMs(null);
                job.setLastError(null);
                job.setUpdatedAtEpochMs(doneNow);
                refundJobRepo.save(job);

                OrderEntity order = orderRepo.findByIdForUpdate(job.getOrderId()).orElse(null);
                if (order != null && order.getPaymentStatus() == PaymentStatus.REFUND_PENDING) {
                    order.setPaymentStatus(PaymentStatus.REFUNDED);
                    order.setUpdatedAtEpochMs(doneNow);
                    orderRepo.save(order);
                    realtime.publishAfterCommit(order.getId(), "payment.refunded", Map.of(
                            "order_id", order.getId(),
                            "payment_status", PaymentStatus.REFUNDED.name(),
                            "gateway_refund_id", gatewayRefundId,
                            "amount", job.getAmount().toPlainString()
                    ));
                }
            });
            log.info("Completed refund job {} for order {} (gateway_refund_id={})",
                    jobId, claimed.getOrderId(), gatewayRefundId);
            return true;
        } catch (Exception e) {
            long failNow = System.currentTimeMillis();
            String errMsg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            if (errMsg.length() > 480) errMsg = errMsg.substring(0, 480);
            final String truncatedErr = errMsg;

            txNew.executeWithoutResult(status -> {
                RefundJobEntity job = refundJobRepo.findById(jobId).orElse(null);
                if (job == null) return;
                int attempts = job.getAttempts() + 1;
                job.setAttempts(attempts);
                job.setLockedBy(null);
                job.setLockedAtEpochMs(null);
                job.setLastError(truncatedErr);
                job.setUpdatedAtEpochMs(failNow);
                if (attempts >= job.getMaxAttempts()) {
                    job.setStatus("DEAD_LETTER");
                    log.error("Refund job {} for order {} moved to DEAD_LETTER after {} attempts: {}",
                            jobId, job.getOrderId(), attempts, truncatedErr);
                } else {
                    long backoffMs = Math.min(MAX_BACKOFF_MS, (1L << Math.min(attempts, 6)) * 1000L);
                    job.setStatus("PENDING");
                    job.setNextAttemptAtEpochMs(failNow + backoffMs);
                    log.warn("Refund job {} for order {} failed (attempt {}/{}), retrying in {}ms: {}",
                            jobId, job.getOrderId(), attempts, job.getMaxAttempts(), backoffMs, truncatedErr);
                }
                refundJobRepo.save(job);
            });
            return false;
        }
    }

    /**
     * Gateway adapter seam. Uses deterministic idempotencyKey (`refund:<orderId>`).
     * Replace body with real payment gateway HTTP refund API call in production.
     */
    protected String executeRefundGateway(RefundJobEntity job, String idempotencyKey) {
        if (job.getAmount() == null || job.getAmount().signum() <= 0) {
            throw new IllegalArgumentException("Invalid refund amount for order " + job.getOrderId());
        }
        String suffix = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .toString().replace("-", "").substring(0, 12);
        return "rfd_" + suffix;
    }
}
