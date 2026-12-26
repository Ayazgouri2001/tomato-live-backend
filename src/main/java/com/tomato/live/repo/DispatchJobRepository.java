package com.tomato.live.repo;

import com.tomato.live.model.DispatchJobEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface DispatchJobRepository extends JpaRepository<DispatchJobEntity, Long> {
    List<DispatchJobEntity> findTop10ByStatusAndNextAttemptAtEpochMsLessThanEqualOrderByCreatedAtEpochMsAsc(
            String status, long now);

    long countByStatus(String status);

    long countByOrderIdAndStatusIn(String orderId, List<String> statuses);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'PROCESSING', j.attempts = j.attempts + 1, j.updatedAtEpochMs = :now " +
           "WHERE j.id = :id AND j.status = 'PENDING' AND j.nextAttemptAtEpochMs <= :now")
    int claimJob(@Param("id") Long id, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'DONE', j.activeOrderKey = NULL, j.updatedAtEpochMs = :now " +
           "WHERE j.id = :id")
    int markDone(@Param("id") Long id, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'PENDING', j.nextAttemptAtEpochMs = :nextAttemptAt, j.updatedAtEpochMs = :now " +
           "WHERE j.id = :id AND j.status = 'PROCESSING'")
    int releaseToPendingWithBackoff(@Param("id") Long id, @Param("nextAttemptAt") long nextAttemptAt, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'DEAD_LETTER', j.activeOrderKey = NULL, j.updatedAtEpochMs = :now " +
           "WHERE j.id = :id AND j.status = 'PROCESSING'")
    int markDeadLetter(@Param("id") Long id, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'PENDING', j.nextAttemptAtEpochMs = :now, j.updatedAtEpochMs = :now " +
           "WHERE j.status = 'PROCESSING' AND j.updatedAtEpochMs < :staleBefore AND j.attempts < :maxAttempts")
    int requeueStaleProcessing(@Param("staleBefore") long staleBefore, @Param("now") long now, @Param("maxAttempts") int maxAttempts);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchJobEntity j SET j.status = 'DEAD_LETTER', j.activeOrderKey = NULL, j.updatedAtEpochMs = :now " +
           "WHERE j.status = 'PROCESSING' AND j.updatedAtEpochMs < :staleBefore AND j.attempts >= :maxAttempts")
    int deadLetterStaleProcessing(@Param("staleBefore") long staleBefore, @Param("now") long now, @Param("maxAttempts") int maxAttempts);
}
