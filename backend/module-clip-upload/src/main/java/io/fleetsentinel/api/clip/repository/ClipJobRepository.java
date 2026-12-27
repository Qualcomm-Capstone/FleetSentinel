package io.fleetsentinel.api.clip.repository;

import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.orm.jpa.SharedEntityManagerCreator;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** Insert and lookup are atomic. Later state changes share the service transaction with the outbox. */
@Repository
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipJobRepository {
    private final EntityManager em;

    public ClipJobRepository(@Qualifier("clipEntityManagerFactory") EntityManagerFactory factory) {
        this.em = SharedEntityManagerCreator.createSharedEntityManager(factory);
    }

    @Transactional("clipTransactionManager")
    public ClipJob insertOrGet(ClipJob job) {
        em.createNativeQuery("""
                INSERT INTO clip_upload_jobs
                  (id,version,vehicle_id,request_id,fingerprint,metadata,bucket,object_key,
                   state,next_attempt,created_at,updated_at,attempts)
                VALUES (?1,0,?2,?3,?4,?5,?6,?7,?8,statement_timestamp(),statement_timestamp(),statement_timestamp(),0)
                ON CONFLICT (vehicle_id,request_id) DO NOTHING
                """)
                .setParameter(1, job.getId()).setParameter(2, job.getVehicleId()).setParameter(3, job.getRequestId())
                .setParameter(4, job.getFingerprint()).setParameter(5, job.getMetadata()).setParameter(6, job.getBucket())
                .setParameter(7, job.getObjectKey()).setParameter(8, job.getState().name()).executeUpdate();
        return em.createQuery("select j from ClipJob j where j.vehicleId=:v and j.requestId=:r", ClipJob.class)
                .setParameter("v", job.getVehicleId()).setParameter("r", job.getRequestId()).getSingleResult();
    }

    public ClipJob find(String id) { return em.find(ClipJob.class, id); }

    public ClipJob lock(String id) { return em.find(ClipJob.class, id, LockModeType.PESSIMISTIC_WRITE); }

    public Optional<ClipJob> lockNextDue() {
        @SuppressWarnings("unchecked")
        List<ClipJob> jobs = em.createNativeQuery("""
                SELECT * FROM clip_upload_jobs
                WHERE state IN ('CREATING','UPLOADING','VERIFYING','STORED','ABORTING')
                  AND next_attempt <= clock_timestamp()
                  AND (lease_until IS NULL OR lease_until < clock_timestamp())
                ORDER BY next_attempt, id LIMIT 1 FOR UPDATE SKIP LOCKED
                """, ClipJob.class).getResultList();
        return jobs.stream().findFirst();
    }

    public void addOutbox(ClipOutbox outbox) { em.persist(outbox); }

    public ClipOutbox outbox(String id) { return em.find(ClipOutbox.class, id); }

    public Instant now() {
        return (Instant) em.createNativeQuery("select clock_timestamp()", Instant.class).getSingleResult();
    }
}
