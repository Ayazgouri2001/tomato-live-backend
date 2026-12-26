package com.tomato.live.repo;

import com.tomato.live.model.ActorEntity;
import com.tomato.live.model.Role;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface ActorRepository extends JpaRepository<ActorEntity, String> {
    Optional<ActorEntity> findByEmail(String email);
    List<ActorEntity> findByRole(Role role);
    List<ActorEntity> findByIdInAndRole(Collection<String> ids, Role role);

    /** Rider-level PESSIMISTIC_WRITE lock serializing concurrent pending-offer capacity reservation. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM ActorEntity a WHERE a.id = :riderId")
    Optional<ActorEntity> findByIdForUpdate(@Param("riderId") String riderId);

    /** Atomic CAS: increment rider load ONLY if strictly below capacity. */
    @Modifying
    @Query("UPDATE ActorEntity a SET a.activeOrders = a.activeOrders + 1 " +
           "WHERE a.id = :riderId AND a.role = com.tomato.live.model.Role.RIDER AND a.activeOrders < a.capacity")
    int tryAcquireCapacitySlot(@Param("riderId") String riderId);

    /** Atomic release when an order reaches DELIVERED or CANCELLED. */
    @Modifying
    @Query("UPDATE ActorEntity a SET a.activeOrders = CASE WHEN a.activeOrders > 0 THEN a.activeOrders - 1 ELSE 0 END " +
           "WHERE a.id = :riderId")
    int releaseCapacitySlot(@Param("riderId") String riderId);
}
