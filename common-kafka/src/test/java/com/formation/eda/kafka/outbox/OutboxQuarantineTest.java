package com.formation.eda.kafka.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ce qui arrive à une ligne qui échoue, et à celle qui n'y arrivera jamais.
 *
 * <p>Sans ce mécanisme, une seule ligne impossible à publier arrête son agrégat <b>pour
 * toujours</b> sans laisser de trace de la cause. Les cas sont réels dans ce dépôt : payload
 * refusé par {@code json.fail.invalid.schema=true}, {@code event_type} absent du registre,
 * sujet non enregistré au Schema Registry.
 */
class OutboxQuarantineTest {

    private static final int MAX_ATTEMPTS = 3;

    private RecordingRepository repository;
    private OutboxQuarantine quarantine;

    @BeforeEach
    void setUp() {
        repository = new RecordingRepository();
        quarantine = new OutboxQuarantine(repository, MAX_ATTEMPTS);
    }

    @Test
    @DisplayName("un echec incremente les tentatives et enregistre la cause")
    void aFailureIncrementsAttemptsAndRecordsTheCause() {
        quarantine.recordFailure(row(1, 0), new IllegalStateException("broker injoignable"));

        assertThat(repository.failures).hasSize(1);
        assertThat(repository.failures.get(0).id()).isEqualTo(1L);
        assertThat(repository.failures.get(0).cause()).contains("broker injoignable");
        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("une trace enorme est tronquee avant d'etre stockee")
    void ahugeStackTraceIsTruncatedBeforeBeingStored() {
        // Sans troncature, l'ecriture de l'erreur echoue elle-meme : la trace est perdue, et la
        // ligne reboucle sans jamais atteindre max-attempts.
        String enorme = "x".repeat(50_000);

        quarantine.recordFailure(row(1, 0), new IllegalStateException(enorme));

        assertThat(repository.failures.get(0).cause().length())
                .isLessThanOrEqualTo(OutboxQuarantine.MAX_ERROR_LENGTH);
    }

    @Test
    @DisplayName("la cause nommee est la racine, pas l'enveloppe")
    void thereportedCauseIsTheRootNotTheWrapper() {
        Exception root = new IllegalArgumentException("payload hors contrat");
        Exception wrapped = new RuntimeException("echec de publication", root);

        quarantine.recordFailure(row(1, 0), wrapped);

        // Une pile d'enveloppes ne dit rien a l'operateur. La racine, si.
        assertThat(repository.failures.get(0).cause()).contains("payload hors contrat");
    }

    @Test
    @DisplayName("atteindre max-attempts met la ligne en quarantaine")
    void reachingMaxAttemptsQuarantinesTheRow() {
        // La ligne a deja echoue MAX_ATTEMPTS - 1 fois : cet echec est le dernier.
        quarantine.recordFailure(row(1, MAX_ATTEMPTS - 1), new IllegalStateException("encore"));

        assertThat(repository.quarantined).containsExactly(1L);
    }

    @Test
    @DisplayName("sous le seuil, la ligne reste retentable")
    void belowTheThresholdTheRowStaysRetryable() {
        quarantine.recordFailure(row(1, MAX_ATTEMPTS - 2), new IllegalStateException("encore"));

        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("un type d'evenement inconnu est mis en quarantaine immediatement")
    void anUnknownEventTypeIsQuarantinedImmediately() {
        // Reessayer n'a aucun sens : le deploiement courant ne sait pas construire cet
        // evenement, et il ne le saura pas davantage dans 500 ms. Attendre max-attempts ne
        // ferait que retarder le signalement de dix tours.
        quarantine.recordFailure(row(1, 0),
                new TransactionalOutboxRowPublisher.UnknownEventTypeException("OrderShippedV7"));

        assertThat(repository.quarantined).containsExactly(1L);
    }

    @Test
    @DisplayName("un publisher occupe n'est pas un echec")
    void abusyPublisherIsNotAFailure() {
        // Une autre instance detient le verrou : rien n'a echoue, le tour suivant reessaiera.
        // Compter cela comme un echec enverrait des lignes saines en quarantaine.
        quarantine.recordFailure(row(1, 0), new TransactionalOutboxRowPublisher.PublisherBusyException());

        assertThat(repository.failures).isEmpty();
        assertThat(repository.quarantined).isEmpty();
    }

    private static OutboxRecord row(long id, int attempts) {
        return new OutboxRecord(id, "order-1", 1, "OrderPlaced", java.util.UUID.randomUUID(),
                "corr-1", "order-1", "shop.order.events.v1", "{\"a\":1}", attempts, null);
    }

    private record Failure(long id, String cause) {
    }

    private static final class RecordingRepository implements OutboxRepository {

        private final List<Failure> failures = new ArrayList<>();
        private final List<Long> quarantined = new ArrayList<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long insert(OutboxRecord record) {
            throw new UnsupportedOperationException();
        }

        @Override
        public java.util.OptionalLong lastPublishedSequence(String aggregateId) {
            return java.util.OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void recordFailure(long id, String cause) {
            failures.add(new Failure(id, cause));
        }

        @Override
        public void quarantine(long id, String cause) {
            quarantined.add(id);
        }
    }
}
