package com.tomato.live.service;

import com.tomato.live.model.DispatchJobEntity;
import com.tomato.live.repo.DispatchJobRepository;
import com.tomato.live.repo.OrderRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Durable DB-outbox-backed async dispatch queue (v21):
 * - Transactional enqueue (`enqueueInCurrentTx`) + standalone `enqueue` both serialize on the
 *   same PESSIMISTIC_WRITE order lock.
 * - Supports exponential backoff retries (`attempts`, `nextAttemptAtEpochMs`) and terminal
 *   `DEAD_LETTER` state after MAX_ATTEMPTS so poison jobs do not retry infinitely.
 */
@Component
public class DispatchQueue {
    public static final int MAX_ATTEMPTS = 5;
    private static final long BASE_BACKOFF_MS = 1_000L;
    private static final long MAX_BACKOFF_MS = 60_000L;

    public record DispatchJob(Long jobId, String orderId, long enqueuedAtEpochMs, int attempts) {}

    private final DispatchJobRepository jobRepo;
    private final OrderRepository orderRepo;
    private final TransactionTemplate txNew;
    private final LinkedBlockingQueue<String> wakeupSignal = new LinkedBlockingQueue<>();

    public DispatchQueue(DispatchJobRepository jobRepo, OrderRepository orderRepo, PlatformTransactionManager txManager) {
        this.jobRepo = jobRepo;
        this.orderRepo = orderRepo;
        this.txNew = new TransactionTemplate(txManager);
        this.txNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public boolean enqueueInCurrentTx(String orderId) {
        if (jobRepo.countByOrderIdAndStatusIn(orderId, List.of("PENDING", "PROCESSING")) > 0) {
            return false;
        }
        long now = System.currentTimeMillis();
        DispatchJobEntity job = new DispatchJobEntity();
        job.setOrderId(orderId);
        job.setActiveOrderKey(orderId);
        job.setStatus("PENDING");
        job.setAttempts(0);
        job.setNextAttemptAtEpochMs(now);
        job.setCreatedAtEpochMs(now);
        job.setUpdatedAtEpochMs(now);
        jobRepo.save(job);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    wakeupSignal.offer(orderId);
                }
            });
        } else {
            wakeupSignal.offer(orderId);
        }
        return true;
    }

    public boolean enqueue(String orderId) {
        long now = System.currentTimeMillis();
        boolean inserted = false;
        try {
            Boolean res = txNew.execute(status -> {
                orderRepo.findByIdForUpdate(orderId);
                if (jobRepo.countByOrderIdAndStatusIn(orderId, List.of("PENDING", "PROCESSING")) > 0) {
                    return false;
                }
                DispatchJobEntity job = new DispatchJobEntity();
                job.setOrderId(orderId);
                job.setActiveOrderKey(orderId);
                job.setStatus("PENDING");
                job.setAttempts(0);
                job.setNextAttemptAtEpochMs(now);
                job.setCreatedAtEpochMs(now);
                job.setUpdatedAtEpochMs(now);
                jobRepo.saveAndFlush(job);
                return true;
            });
            inserted = Boolean.TRUE.equals(res);
        } catch (DataIntegrityViolationException duplicateActiveJob) {
            return false;
        }
        if (inserted) {
            wakeupSignal.offer(orderId);
        }
        return inserted;
    }

    public DispatchJob poll(long timeoutMs) throws InterruptedException {
        DispatchJob claimed = claimNextPending();
        if (claimed != null) return claimed;

        wakeupSignal.poll(timeoutMs, TimeUnit.MILLISECONDS);
        return claimNextPending();
    }

    private DispatchJob claimNextPending() {
        long now = System.currentTimeMillis();
        return txNew.execute(status -> {
            List<DispatchJobEntity> pending =
                    jobRepo.findTop10ByStatusAndNextAttemptAtEpochMsLessThanEqualOrderByCreatedAtEpochMsAsc("PENDING", now);
            for (DispatchJobEntity j : pending) {
                if (jobRepo.claimJob(j.getId(), now) == 1) {
                    return new DispatchJob(j.getId(), j.getOrderId(), j.getCreatedAtEpochMs(), j.getAttempts() + 1);
                }
            }
            return null;
        });
    }

    public void ack(Long jobId) {
        if (jobId == null) return;
        long now = System.currentTimeMillis();
        txNew.executeWithoutResult(status -> jobRepo.markDone(jobId, now));
    }

    /** Release failed job with exponential backoff, or move to DEAD_LETTER once MAX_ATTEMPTS is reached. */
    public void release(Long jobId) {
        if (jobId == null) return;
        long now = System.currentTimeMillis();
        txNew.executeWithoutResult(status -> {
            DispatchJobEntity job = jobRepo.findById(jobId).orElse(null);
            if (job == null) return;
            if (job.getAttempts() >= MAX_ATTEMPTS) {
                jobRepo.markDeadLetter(jobId, now);
            } else {
                long shift = Math.min(job.getAttempts(), 10);
                long backoffMs = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * (1L << shift));
                jobRepo.releaseToPendingWithBackoff(jobId, now + backoffMs, now);
            }
        });
    }

    public void requeueStale(long staleAfterMs) {
        long now = System.currentTimeMillis();
        long staleBefore = now - staleAfterMs;
        txNew.executeWithoutResult(status -> {
            jobRepo.deadLetterStaleProcessing(staleBefore, now, MAX_ATTEMPTS);
            jobRepo.requeueStaleProcessing(staleBefore, now, MAX_ATTEMPTS);
        });
    }

    public int size() {
        return (int) jobRepo.countByStatus("PENDING");
    }
}
