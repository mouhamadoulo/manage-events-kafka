package com.formation.eda.notification.infrastructure.persistence;

import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le seuil et la borne de la purge d'idempotence, sans base.
 *
 * <p>Ce qui est vérifié ici est le <b>calcul</b> : quel instant est passé au SQL, et avec quelle
 * borne. Le SQL lui-même exige un vrai Postgres — {@code processed_at} et le sous-select sur la
 * clé composite — et il est vérifié par {@code OutboxMaintenanceIT} dans {@code order-service},
 * qui applique la même migration partagée.
 */
class ProcessedEventMaintenanceTest {

    private static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");

    @Test
    @DisplayName("le seuil est maintenant moins la retention")
    void theThresholdIsNowMinusTheRetention() {
        RecordingStore store = new RecordingStore();
        ProcessedEventMaintenance maintenance = new ProcessedEventMaintenance(
                store, Duration.ofDays(30), Clock.fixed(NOW, ZoneOffset.UTC));

        maintenance.purge();

        assertThat(store.threshold).isEqualTo(Instant.parse("2026-10-30T12:00:00Z"));
    }

    @Test
    @DisplayName("la purge est bornee a un lot")
    void thePurgeIsBoundedToOneBatch() {
        // Sans borne, la premiere purge apres des mois de fonctionnement supprimerait des
        // millions de lignes en une transaction : un verrou long et un WAL qui gonfle.
        RecordingStore store = new RecordingStore();
        new ProcessedEventMaintenance(store, Duration.ofDays(30), Clock.fixed(NOW, ZoneOffset.UTC))
                .purge();

        assertThat(store.limit).isEqualTo(ProcessedEventMaintenance.PURGE_BATCH);
        assertThat(store.limit).isPositive();
    }

    @Test
    @DisplayName("le nombre de marques supprimees est rendu")
    void theNumberOfDeletedMarksIsReturned() {
        RecordingStore store = new RecordingStore();
        store.deleted = 42;

        int supprimees = new ProcessedEventMaintenance(
                store, Duration.ofDays(30), Clock.fixed(NOW, ZoneOffset.UTC)).purge();

        assertThat(supprimees).isEqualTo(42);
    }

    private static final class RecordingStore implements ProcessedEventStore {

        private Instant threshold;
        private int limit;
        private int deleted;

        @Override
        public boolean markProcessed(UUID eventId, String consumerGroup, String sourceTopic) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void forget(UUID eventId, String consumerGroup) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int purgeBefore(Instant threshold, int limit) {
            this.threshold = threshold;
            this.limit = limit;
            return deleted;
        }
    }
}
