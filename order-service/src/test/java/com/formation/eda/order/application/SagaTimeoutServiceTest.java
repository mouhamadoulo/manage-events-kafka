package com.formation.eda.order.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.ExpiredSaga;
import com.formation.eda.order.domain.OrderSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le seul changement d'etat du projet qu'aucun evenement ne declenche.
 *
 * <p>Ce qui s'y joue : une choregraphie n'a <b>personne</b> pour constater qu'il ne s'est rien
 * passe. Sans ce balayage, une commande dont le participant est tombe reste en attente pour
 * toujours — le client est peut-etre debite, le stock peut-etre reserve, et rien dans le systeme
 * ne le dira jamais. C'est le prix exact de l'absence d'orchestrateur.
 */
@ExtendWith(InTransaction.class)
class SagaTimeoutServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final SweepableStore store = new SweepableStore();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());
    private final InMemoryOrderHistory history = new InMemoryOrderHistory();

    private SagaTimeoutService service(Duration timeout, int batchSize) {
        return new SagaTimeoutService(store, outbox, history.appender(), timeout, batchSize);
    }

    private static ExpiredSaga expired(String orderId, OrderStatus status, Duration stuckFor) {
        return new ExpiredSaga(orderId, "customer-7", status, "correlation-" + orderId, stuckFor);
    }

    private List<OrderCancelled> published() {
        return outboxRepository.written.stream()
                .map(record -> mapper.readValue(record.payload(), OrderCancelled.class))
                .toList();
    }

    @Test
    @DisplayName("une commande immobile est annulee, et le fait porte la correlation de l'affaire")
    void astuckOrderIsCancelledKeepingItsCorrelation() {
        store.expire(expired("order-1", OrderStatus.PENDING_PAYMENT, Duration.ofMinutes(20)));

        assertThat(service(Duration.ofMinutes(15), 100).sweep()).isEqualTo(1);

        assertThat(store.statusOf("order-1")).isEqualTo(OrderStatus.CANCELLED);
        OutboxRecord written = outboxRepository.written.getFirst();
        assertThat(written.topic()).isEqualTo(Topics.ORDER_EVENTS);
        assertThat(written.partitionKey()).isEqualTo("order-1");

        OrderCancelled cancelled = published().getFirst();
        assertThat(cancelled.reason()).isEqualTo(OrderCancelled.TIMEOUT);
        // La trace survit a une saga MORTE : c'est le seul lien entre cette annulation et les
        // evenements qui l'ont precedee, et une expiration n'a aucune enveloppe d'ou partir.
        assertThat(cancelled.envelope().correlationId()).isEqualTo("correlation-order-1");
        // Et rien n'a cause cet evenement : le dire autrement serait mentir.
        assertThat(cancelled.envelope().causationId()).isNull();
        // Le detail dit DEPUIS QUOI elle est morte : sans l'etat, une annulation par expiration
        // ne distingue pas « jamais payee » de « payee et jamais servie », qui n'appellent pas
        // les memes compensations.
        assertThat(cancelled.detail()).contains("20 minutes").contains("PENDING_PAYMENT");
    }

    @Test
    @DisplayName("tous les etats non terminaux expirent, pas seulement l'attente de paiement")
    void everyNonTerminalStateExpires() {
        // Une commande PAYEE dont le stock ne repond jamais est pire qu'une commande sans
        // paiement : le client est debite. La limiter a PENDING_PAYMENT laisserait precisement
        // les cas couteux hors du filet.
        store.expire(expired("order-a", OrderStatus.PENDING_PAYMENT, Duration.ofMinutes(20)));
        store.expire(expired("order-b", OrderStatus.PENDING_STOCK, Duration.ofMinutes(31)));
        store.expire(expired("order-c", OrderStatus.PENDING_SHIPMENT, Duration.ofHours(3)));

        assertThat(service(Duration.ofMinutes(15), 100).sweep()).isEqualTo(3);

        assertThat(published()).extracting(OrderCancelled::orderId)
                .containsExactlyInAnyOrder("order-a", "order-b", "order-c");
        assertThat(published()).extracting(OrderCancelled::detail)
                .anyMatch(detail -> detail.contains("3 heures"));
    }

    @Test
    @DisplayName("un age de moins d'une minute se dit en secondes")
    void asubMinuteAgeIsSaidInSeconds() {
        // Un arrondi vers le bas donnait « expiree apres 0 minutes », et ce detail est la SEULE
        // information que porte l'evenement sur l'anciennete de l'abandon.
        store.expire(expired("order-1", OrderStatus.PENDING_SHIPMENT, Duration.ofSeconds(54)));

        service(Duration.ofSeconds(45), 100).sweep();

        assertThat(published().getFirst().detail()).contains("54 secondes");
    }

    @Test
    @DisplayName("un tour qui ne trouve rien n'ecrit rien")
    void anemptySweepWritesNothing() {
        // Le cas 99 fois sur 100. Il doit etre gratuit, et muet.
        assertThat(service(Duration.ofMinutes(15), 100).sweep()).isZero();

        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("le lot est borne, et le reste attend le tour suivant")
    void thebatchIsBounded() {
        // Un balayage non borne qui tomberait sur dix mille commandes tiendrait une transaction
        // et autant de verrous pendant toute la publication.
        for (int i = 0; i < 5; i++) {
            store.expire(expired("order-" + i, OrderStatus.PENDING_STOCK, Duration.ofHours(1)));
        }

        SagaTimeoutService service = service(Duration.ofMinutes(15), 2);

        assertThat(service.sweep()).isEqualTo(2);
        assertThat(service.sweep()).isEqualTo(2);
        assertThat(service.sweep()).isEqualTo(1);
        assertThat(service.sweep()).isZero();

        assertThat(outboxRepository.written).hasSize(5);
    }

    @Test
    @DisplayName("la duree demandee est bien celle qui est transmise au verrouillage")
    void theconfiguredTimeoutIsTheOneUsed() {
        // Le filtre est fait par la BASE, avec son horloge : ce test garde le seul endroit ou le
        // reglage pourrait etre perdu en silence entre la configuration et la requete.
        service(Duration.ofSeconds(90), 7).sweep();

        assertThat(store.lastTimeout).isEqualTo(Duration.ofSeconds(90));
        assertThat(store.lastLimit).isEqualTo(7);
    }

    @Test
    @DisplayName("une transition refusee sous le verrou fait echouer le tour entier")
    void arefusedTransitionFailsTheWholeSweep() {
        // Ne peut pas arriver tant que le verrou du lot est tenu. Si cela arrive, c'est qu'un
        // chemin de code l'a perdu : la transaction entiere est annulee, aucune ligne ne part a
        // moitie, et le tour suivant reprendra tout.
        store.expire(expired("order-1", OrderStatus.PENDING_STOCK, Duration.ofHours(1)));
        store.refuseAdvance = true;

        assertThatThrownBy(() -> service(Duration.ofMinutes(15), 100).sweep())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("order-1");
    }

    // --- doublures en memoire -------------------------------------------------------------

    private static final class SweepableStore implements OrderSagaStore {

        private final Map<String, ExpiredSaga> expired = new TreeMap<>();
        private final Map<String, OrderStatus> statuses = new TreeMap<>();
        private Duration lastTimeout;
        private int lastLimit;
        private boolean refuseAdvance;

        void expire(ExpiredSaga saga) {
            expired.put(saga.orderId(), saga);
            statuses.put(saga.orderId(), saga.status());
        }

        OrderStatus statusOf(String orderId) {
            return statuses.get(orderId);
        }

        @Override
        public List<ExpiredSaga> lockExpired(Duration timeout, int limit) {
            lastTimeout = timeout;
            lastLimit = limit;
            return expired.values().stream()
                    .filter(saga -> !statuses.get(saga.orderId()).isTerminal())
                    .limit(limit)
                    .toList();
        }

        @Override
        public boolean advance(String orderId, OrderStatus expectedStatus, OrderStatus next) {
            if (refuseAdvance || statuses.get(orderId) != expectedStatus) {
                return false;
            }
            statuses.put(orderId, next);
            return true;
        }

        @Override
        public Optional<OrderSaga> lock(String orderId) {
            return Optional.empty();
        }

        @Override
        public boolean recordReservation(String orderId, String sku, int quantity) {
            return false;
        }

        @Override
        public Set<String> expectedSkus(String orderId) {
            return Set.of();
        }

        @Override
        public Set<String> reservedSkus(String orderId) {
            return Set.of();
        }
    }

    private static final class RecordingOutboxRepository implements OutboxRepository {

        private final List<OutboxRecord> written = new ArrayList<>();
        private final Map<String, Long> sequences = new LinkedHashMap<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            return sequences.merge(aggregateId, 1L, Long::sum);
        }

        @Override
        public long insert(OutboxRecord record) {
            written.add(record);
            return written.size();
        }

        @Override
        public OptionalLong lastPublishedSequence(String aggregateId) {
            return OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            return List.of();
        }
    }
}
