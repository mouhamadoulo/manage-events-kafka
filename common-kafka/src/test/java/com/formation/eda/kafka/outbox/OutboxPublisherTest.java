package com.formation.eda.kafka.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L'ordre de publication, sans base ni broker.
 *
 * <p>Ce qui est testé ici est la seule chose qui ne se voit pas dans le SQL : <b>quelles lignes
 * le publisher accepte de publier, et dans quel ordre</b>. La contiguïté par agrégat est
 * décidée en Java précisément pour être testable à ce niveau — les propriétés qui exigent
 * Postgres ({@code SKIP LOCKED}, le verrou consultatif, l'atomicité du marquage) sont vérifiées
 * par {@code OutboxPublisherIT}.
 */
class OutboxPublisherTest {

    private FakeRepository repository;
    private RecordingRowPublisher rows;
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        repository = new FakeRepository();
        rows = new RecordingRowPublisher();
        // La vraie quarantaine, pas un double : son comportement est teste a part par
        // OutboxQuarantineTest, et ce qu'on veut verifier ici est que la boucle l'APPELLE.
        // Ce qu'aucun des deux tests ne peut prouver, c'est le REQUIRES_NEW — il demande
        // une vraie transaction, donc OutboxMaintenanceIT.
        publisher = new OutboxPublisher(repository, rows, new OutboxQuarantine(repository, new OutboxProperties(
                java.time.Duration.ofMillis(500), 100, 10, java.time.Duration.ofDays(7),
                java.time.Duration.ofSeconds(1), java.time.Duration.ofMinutes(1),
                java.time.Duration.ZERO)), 100);
    }

    @Test
    @DisplayName("une sequence contigue est publiee")
    void aContiguousSequenceIsPublished() {
        repository.pending(row(1, "order-1", 1), row(2, "order-1", 2));

        publisher.publishPending();

        assertThat(rows.publishedIds).containsExactly(1L, 2L);
    }

    @Test
    @DisplayName("un trou dans la sequence arrete l'agregat")
    void aGapInTheSequenceStopsTheAggregate() {
        // La sequence 1 n'est pas encore visible : sa transaction d'ecriture n'a pas commite,
        // ou elle a echoue. Publier la 2 maintenant casserait l'ordre par agregat de facon
        // definitive — l'ordre des offsets Kafka ne se corrige pas apres coup.
        repository.pending(row(2, "order-1", 2));

        publisher.publishPending();

        assertThat(rows.publishedIds).isEmpty();
    }

    @Test
    @DisplayName("la premiere sequence d'un agregat est publiee, pas attendue")
    void theFirstSequenceOfAnAggregateIsPublished() {
        // Aucune ligne publiee pour cet agregat : la sequence attendue est 1, pas 0. Un
        // `lastPublishedSequence` vide ne doit pas faire attendre une sequence 0 qui
        // n'existera jamais.
        repository.pending(row(1, "order-neuf", 1));

        publisher.publishPending();

        assertThat(rows.publishedIds).containsExactly(1L);
    }

    @Test
    @DisplayName("un agregat bloque n'empeche pas les autres d'avancer")
    void otherAggregatesAreStillPublishedWhenOneIsStuck() {
        repository.pending(row(1, "order-bloque", 2), row(2, "order-sain", 1));

        publisher.publishPending();

        // Le trou de order-bloque ne doit pas geler toute l'outbox : seul son agregat attend.
        assertThat(rows.publishedIds).containsExactly(2L);
    }

    @Test
    @DisplayName("la publication reprend apres la derniere sequence publiee")
    void publicationResumesAfterTheLastPublishedSequence() {
        repository.published("order-1", 4);
        repository.pending(row(9, "order-1", 5), row(10, "order-1", 6));

        publisher.publishPending();

        assertThat(rows.publishedIds).containsExactly(9L, 10L);
    }

    @Test
    @DisplayName("un echec arrete l'agregat mais garde les lignes deja publiees")
    void aFailureStopsTheAggregateButKeepsAlreadyPublishedRows() {
        repository.pending(row(1, "order-1", 1), row(2, "order-1", 2), row(3, "order-1", 3));
        rows.failOn(2L);

        publisher.publishPending();

        // Les deux points du test :
        //  - la ligne 1 reste publiee. C'est la correction du rollback de lot : avec une
        //    transaction par lot, elle aurait ete annulee et republiee a CHAQUE tour de
        //    polling, indefiniment ;
        //  - la ligne 3 n'est pas publiee. Sauter la 2 casserait l'ordre de l'agregat.
        assertThat(rows.publishedIds).containsExactly(1L);
    }

    @Test
    @DisplayName("un echec sur un agregat n'arrete pas les autres")
    void aFailureOnOneAggregateDoesNotStopTheOthers() {
        repository.pending(row(1, "order-a", 1), row(2, "order-b", 1));
        rows.failOn(1L);

        publisher.publishPending();

        assertThat(rows.publishedIds).containsExactly(2L);
    }

    @Test
    @DisplayName("un echec est enregistre sur la ligne, sinon elle reboucle pour toujours")
    void aFailureIsRecordedOnTheRow() {
        // Sans cet appel, `attempts` n'augmente jamais : la ligne n'atteint jamais
        // max-attempts, ne part jamais en quarantaine, et la boucle la reessaie toutes les
        // 500 ms indefiniment sans que rien ne le dise.
        repository.pending(row(1, "order-a", 1));
        rows.failOn(1L);

        publisher.publishPending();

        assertThat(repository.failures).containsExactly(1L);
        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("l'echec d'un agregat n'enregistre rien sur les lignes des autres")
    void aFailureIsNotRecordedOnOtherAggregatesRows() {
        repository.pending(row(1, "order-a", 1), row(2, "order-b", 1));
        rows.failOn(1L);

        publisher.publishPending();

        assertThat(repository.failures).containsExactly(1L);
        assertThat(rows.publishedIds).containsExactly(2L);
    }

    @Test
    @DisplayName("un trou dans la sequence n'est pas un echec de la ligne")
    void aGapIsNotRecordedAsAFailureOfTheRow() {
        // La ligne 2 est parfaitement saine : c'est la 1 qui manque. Compter l'attente comme
        // un echec enverrait, au bout de max-attempts tours de polling, une ligne valide en
        // quarantaine — et arreterait son agregat pour de bon.
        repository.pending(row(2, "order-1", 2));

        publisher.publishPending();

        assertThat(repository.failures).isEmpty();
        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("les lignes sont publiees dans l'ordre des sequences, pas des ids")
    void rowsArePublishedInSequenceOrderNotIdOrder() {
        // Le cas que `order by id` rate : la sequence 1 a recu un id PLUS GRAND que la
        // sequence 2, parce que son INSERT est parti apres. Un bigserial est attribue a
        // l'INSERT, pas au COMMIT.
        repository.pending(row(42, "order-1", 1), row(7, "order-1", 2));

        publisher.publishPending();

        assertThat(rows.publishedIds).containsExactly(42L, 7L);
    }

    @Test
    @DisplayName("un agregat dont la sequence est RETOMBEE sous son progres est mis en quarantaine")
    void anAggregateWhoseSequenceFellBelowItsProgressIsQuarantined() {
        // La situation exacte observee en production le 2026-12-31 : le progres dit 6, la plus
        // petite ligne en attente porte 1. Aucune ecriture future ne peut combler cela — les
        // sequences ne reculent pas, et l'index unique interdit de reecrire la 6. L'agregat est
        // donc bloque POUR TOUJOURS, et il l'etait en log.debug, donc en silence.
        repository.published("SKU-9", 6);
        repository.pending(row(1, "SKU-9", 1), row(2, "SKU-9", 2));

        publisher.publishPending();

        assertThat(rows.publishedIds).isEmpty();
        assertThat(repository.quarantined)
                .as("un blocage definitif doit etre visible : la quarantaine est ce que "
                        + "l'indicateur de sante et l'alerte EdaOutboxStuck regardent deja")
                .containsExactly(1L);
    }

    @Test
    @DisplayName("un agregat qui attend une sequence A VENIR reste en attente, sans quarantaine")
    void anAggregateWaitingForAFutureSequenceStaysPending() {
        // L'autre sens du trou, et il ne se traite pas pareil : la ligne 2 n'a peut-etre pas
        // encore commite. Quarantiner ici condamnerait une situation parfaitement normale — c'est
        // la distinction transitoire / definitif de P11-T7, appliquee a l'ordre des sequences.
        repository.published("SKU-9", 1);
        repository.pending(row(1, "SKU-9", 3));

        publisher.publishPending();

        assertThat(rows.publishedIds).isEmpty();
        assertThat(repository.quarantined)
                .as("une sequence a venir peut encore arriver : rien a condamner")
                .isEmpty();
    }

    private static OutboxRecord row(long id, String aggregateId, long sequence) {
        return new OutboxRecord(id, aggregateId, sequence, "OrderPlaced", UUID.randomUUID(),
                "corr-1", aggregateId, "shop.order.events.v1", "{\"a\":1}", 0, null);
    }

    private static final class FakeRepository implements OutboxRepository {

        private final List<OutboxRecord> pending = new ArrayList<>();
        private final java.util.Map<String, Long> publishedSequences = new java.util.HashMap<>();
        private final List<Long> failures = new ArrayList<>();
        private final List<Long> quarantined = new ArrayList<>();

        void pending(OutboxRecord... records) {
            pending.addAll(List.of(records));
        }

        void published(String aggregateId, long sequence) {
            publishedSequences.put(aggregateId, sequence);
        }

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
            Long sequence = publishedSequences.get(aggregateId);
            return sequence == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(sequence);
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            return List.copyOf(pending);
        }

        @Override
        public void recordFailure(long id, String cause, java.time.Instant nextAttemptAt) {
            failures.add(id);
        }

        @Override
        public void quarantine(long id, String cause) {
            quarantined.add(id);
        }
    }

    /** Publie une ligne, ou echoue : c'est tout ce que la boucle a besoin de savoir faire. */
    private static final class RecordingRowPublisher implements OutboxRowPublisher {

        private final List<Long> publishedIds = new ArrayList<>();
        private Long failingId;

        void failOn(long id) {
            this.failingId = id;
        }

        @Override
        public void publishOne(OutboxRecord record) {
            if (failingId != null && failingId == record.id()) {
                throw new IllegalStateException("echec de publication simule");
            }
            publishedIds.add(record.id());
        }
    }
}
