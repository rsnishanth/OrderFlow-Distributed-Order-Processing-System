package com.nishanth.orderservice.repository;

import com.nishanth.orderservice.model.ProcessedEvent;
import java.time.Instant;
import java.util.Collection;
import java.util.Set;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

@Repository
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    @Modifying
    @Query(
            value = "INSERT INTO processed_events (event_id, event_type, processed_at) "
                    + "VALUES (:eventId, :eventType, :processedAt) "
                    + "ON CONFLICT (event_id) DO NOTHING",
            nativeQuery = true
    )
    int insertIfAbsent(
            @Param("eventId") String eventId,
            @Param("eventType") String eventType,
            @Param("processedAt") Instant processedAt
    );

    @Query("select p.eventId from ProcessedEvent p where p.eventId in :eventIds")
    Set<String> findExistingEventIds(@Param("eventIds") Collection<String> eventIds);
}
