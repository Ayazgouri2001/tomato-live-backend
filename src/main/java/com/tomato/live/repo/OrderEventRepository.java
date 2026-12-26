package com.tomato.live.repo;

import com.tomato.live.model.OrderEventEntity;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface OrderEventRepository extends JpaRepository<OrderEventEntity, Long> {
    List<OrderEventEntity> findByOrderIdOrderByIdAsc(String orderId);

    /** Cursor-based DB-level replay query (avoids loading entire order event history into memory). */
    List<OrderEventEntity> findTop100ByOrderIdAndIdGreaterThanOrderByIdAsc(String orderId, Long afterId);

    List<OrderEventEntity> findByOrderIdAndIdGreaterThanOrderByIdAsc(String orderId, Long afterId, Pageable pageable);

    Optional<OrderEventEntity> findFirstByOrderIdOrderByIdDesc(String orderId);
}
