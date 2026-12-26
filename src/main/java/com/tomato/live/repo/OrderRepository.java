package com.tomato.live.repo;

import com.tomato.live.model.OrderEntity;
import com.tomato.live.model.OrderStatus;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<OrderEntity, String> {
    List<OrderEntity> findTop50ByStatusAndRiderIdIsNullOrderByCreatedAtEpochMsAsc(OrderStatus status);
    List<OrderEntity> findByRiderIdAndStatusIn(String riderId, List<OrderStatus> statuses);
    List<OrderEntity> findTop100ByStatusNotInOrderByUpdatedAtEpochMsAsc(List<OrderStatus> statuses);
    List<OrderEntity> findByStatusNotIn(List<OrderStatus> statuses);
    long countByStatusAndRiderIdIsNull(OrderStatus status);
    long countByStatusNotIn(List<OrderStatus> statuses);

    /** Order-level PESSIMISTIC_WRITE lock serializing multi-instance dispatch on the same order. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT o FROM OrderEntity o WHERE o.id = :orderId")
    Optional<OrderEntity> findByIdForUpdate(@Param("orderId") String orderId);

    /** Atomic CAS: assign order ONLY if currently READY and unassigned (riderId IS NULL).
     *  Uses clearAutomatically=true, flushAutomatically=true so subsequent findById() sees fresh DB state. */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE OrderEntity o SET o.riderId = :riderId, o.etaSeconds = COALESCE(:etaSeconds, o.etaSeconds), " +
           "o.batchId = COALESCE(:batchId, o.batchId), o.updatedAtEpochMs = :now " +
           "WHERE o.id = :orderId AND o.riderId IS NULL AND o.status = com.tomato.live.model.OrderStatus.READY")
    int tryAssignRider(
            @Param("orderId") String orderId,
            @Param("riderId") String riderId,
            @Param("etaSeconds") Integer etaSeconds,
            @Param("batchId") String batchId,
            @Param("now") long now
    );

    /** Dedicated atomic ETA & location timestamp update (bypasses @Version so GPS pings never conflict with status transitions). */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE OrderEntity o SET o.etaSeconds = :etaSeconds, o.locationUpdatedAtEpochMs = :now " +
           "WHERE o.id = :orderId AND o.riderId = :riderId AND o.status IN (com.tomato.live.model.OrderStatus.READY, com.tomato.live.model.OrderStatus.PICKED_UP)")
    int updateLocationEta(@Param("orderId") String orderId, @Param("riderId") String riderId, @Param("etaSeconds") Integer etaSeconds, @Param("now") long now);
}
