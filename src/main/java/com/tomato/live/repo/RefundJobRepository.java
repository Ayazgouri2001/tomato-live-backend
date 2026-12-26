package com.tomato.live.repo;

import com.tomato.live.model.RefundJobEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface RefundJobRepository extends JpaRepository<RefundJobEntity, Long> {
    Optional<RefundJobEntity> findByOrderId(String orderId);
    boolean existsByOrderId(String orderId);

    List<RefundJobEntity> findTop20ByStatusAndNextAttemptAtEpochMsLessThanEqualOrderByNextAttemptAtEpochMsAsc(
            String status, long nowMs);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE RefundJobEntity j SET j.status = 'PROCESSING', j.lockedBy = :workerId, " +
           "j.lockedAtEpochMs = :now, j.updatedAtEpochMs = :now " +
           "WHERE j.id = :id AND j.status = 'PENDING' AND j.nextAttemptAtEpochMs <= :now")
    int tryClaimJob(@Param("id") Long id, @Param("workerId") String workerId, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE RefundJobEntity j SET j.status = 'PENDING', j.lockedBy = NULL, " +
           "j.lockedAtEpochMs = NULL, j.nextAttemptAtEpochMs = :now, j.updatedAtEpochMs = :now " +
           "WHERE j.status = 'PROCESSING' AND j.lockedAtEpochMs < :staleBefore")
    int releaseStuckJobs(@Param("staleBefore") long staleBefore, @Param("now") long now);
}
