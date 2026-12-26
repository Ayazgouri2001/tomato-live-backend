package com.tomato.live.repo;

import com.tomato.live.model.DispatchOfferEntity;
import com.tomato.live.model.OfferStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;

public interface DispatchOfferRepository extends JpaRepository<DispatchOfferEntity, String> {
    List<DispatchOfferEntity> findByRiderIdAndStatusAndExpiresAtEpochMsGreaterThanOrderByCreatedAtEpochMsAsc(
            String riderId, OfferStatus status, long now);

    List<DispatchOfferEntity> findByOrderIdAndStatusAndExpiresAtEpochMsGreaterThan(
            String orderId, OfferStatus status, long now);

    List<DispatchOfferEntity> findByOrderIdAndStatusIn(String orderId, List<OfferStatus> statuses);

    List<DispatchOfferEntity> findTop50ByStatusAndExpiresAtEpochMsLessThanEqualOrderByExpiresAtEpochMsAsc(
            OfferStatus status, long now);

    long countByRiderIdAndStatusAndExpiresAtEpochMsGreaterThan(String riderId, OfferStatus status, long now);

    @Query("SELECT DISTINCT o.orderId FROM DispatchOfferEntity o " +
           "WHERE o.orderId IN :orderIds AND o.status = :status AND o.expiresAtEpochMs > :now")
    List<String> findActiveOfferOrderIds(
            @Param("orderIds") Collection<String> orderIds,
            @Param("status") OfferStatus status,
            @Param("now") long now);

    @Query("SELECT o.riderId, COUNT(o) FROM DispatchOfferEntity o " +
           "WHERE o.riderId IN :riderIds AND o.status = :status AND o.expiresAtEpochMs > :now " +
           "GROUP BY o.riderId")
    List<Object[]> countActiveOffersByRiderIds(
            @Param("riderIds") Collection<String> riderIds,
            @Param("status") OfferStatus status,
            @Param("now") long now);

    boolean existsByOrderIdAndRiderIdAndStatusAndExpiresAtEpochMsGreaterThan(
            String orderId, String riderId, OfferStatus status, long now);

    /** Atomic CAS: accept offer ONLY if still PENDING and unexpired; clears activeOrderKey. */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchOfferEntity o SET o.status = com.tomato.live.model.OfferStatus.ACCEPTED, " +
           "o.activeOrderKey = NULL, o.respondedAtEpochMs = :now " +
           "WHERE o.id = :offerId AND o.riderId = :riderId " +
           "AND o.status = com.tomato.live.model.OfferStatus.PENDING AND o.expiresAtEpochMs > :now")
    int tryAcceptOffer(@Param("offerId") String offerId, @Param("riderId") String riderId, @Param("now") long now);

    /** Atomic CAS: explicitly decline a PENDING offer; clears activeOrderKey. */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchOfferEntity o SET o.status = com.tomato.live.model.OfferStatus.DECLINED, " +
           "o.activeOrderKey = NULL, o.respondedAtEpochMs = :now " +
           "WHERE o.id = :offerId AND o.riderId = :riderId " +
           "AND o.status = com.tomato.live.model.OfferStatus.PENDING")
    int tryDeclineOffer(@Param("offerId") String offerId, @Param("riderId") String riderId, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchOfferEntity o SET o.status = com.tomato.live.model.OfferStatus.SUPERSEDED, " +
           "o.activeOrderKey = NULL, o.respondedAtEpochMs = :now " +
           "WHERE o.orderId = :orderId AND o.id <> :acceptedOfferId AND o.status = com.tomato.live.model.OfferStatus.PENDING")
    int supersedeOtherOffers(@Param("orderId") String orderId, @Param("acceptedOfferId") String acceptedOfferId, @Param("now") long now);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE DispatchOfferEntity o SET o.status = com.tomato.live.model.OfferStatus.SUPERSEDED, " +
           "o.activeOrderKey = NULL, o.respondedAtEpochMs = :now " +
           "WHERE o.orderId = :orderId AND o.status = com.tomato.live.model.OfferStatus.PENDING")
    int cancelPendingOffersForOrder(@Param("orderId") String orderId, @Param("now") long now);
}
