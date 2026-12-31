package com.formation.eda.inventory.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLineSnapshot;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.inventory.domain.Reservation;
import com.formation.eda.inventory.domain.StockState;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/**
 * La liberation du stock d'une commande annulee (§5.3).
 *
 * <p>Ce qui s'y joue, et qu'aucun des deux n'est evident :
 * <ul>
 *   <li>rendre le stock <b>une seule fois</b>, quelle que soit la relivraison de
 *       l'{@code OrderCancelled} — rendre deux fois ferait apparaitre l'article en double dans
 *       l'inventaire, et rien dans le systeme ne le signalerait ;
 *   <li>une annulation qui arrive <b>avant</b> toute decision de stock doit etre MEMORISEE
 *       (§6.4), sans quoi la reservation qui suit poserait du stock pour une commande morte.
 * </ul>
 */
class ReleaseStockServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemoryLines lines = new InMemoryLines();
    private final InMemoryLedger ledger = new InMemoryLedger();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());

    private final ReleaseStockService service = new ReleaseStockService(
            lines,
            ledger,
            outbox,
            Clock.fixed(Instant.parse("2026-12-20T10:00:00Z"), ZoneOffset.UTC));

    private static OrderCancelled cancelled(String orderId) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine("SKU-A", 2, new BigDecimal("10.00"))), "EUR");
        return OrderCancelled.byTimeout(placed.envelope().correlationId(), orderId, "customer-7",
                "expiree apres 15 minutes en PENDING_SHIPMENT");
    }

    /** Une commande de deux articles, reservee : l'etat juste avant une expiration. */
    private void givenReserved(String orderId) {
        lines.remember(orderId, List.of(
                new OrderLineSnapshot("SKU-A", 2),
                new OrderLineSnapshot("SKU-B", 3)));
        ledger.stock.put("SKU-A", 8);
        ledger.stock.put("SKU-B", 7);
        // Le RESERVE, et pas seulement le disponible : une reservation a pose les deux, et c'est
        // ce que la table garantit ensemble (CHECK stock_reserved_positive). Un faux qui ne
        // seedait que le disponible fabriquait un etat que la base refuse — invisible tant que
        // rien ne publiait cet etat, et c'est P9-T10 qui l'a revele en levant sur reserved < 0.
        ledger.reservedStock.put("SKU-A", 2);
        ledger.reservedStock.put("SKU-B", 3);
        ledger.claim(Reservation.reserved(orderId, Instant.parse("2026-12-20T09:00:00Z")));
    }

    /**
     * Les {@code StockReleased} seuls : le topic des deltas ne porte qu'eux.
     *
     * <p>WHY filtrer sur le type et non lire toutes les lignes : depuis P9-T10, chaque mouvement
     * ecrit DEUX lignes d'outbox — le delta sur {@code shop.inventory.events.v1}, l'etat sur
     * {@code shop.inventory.state.v1}. Les lire toutes comme des {@code StockReleased} ferait
     * passer un etat pour un delta.
     */
    private List<StockReleased> published() {
        return outboxRepository.written.stream()
                .filter(record -> record.eventType().equals(StockReleased.TYPE))
                .map(record -> mapper.readValue(record.payload(), StockReleased.class))
                .toList();
    }

    /** Les etats publies sur le topic compacte, dans l'ordre. */
    private List<StockStateChanged> states() {
        return outboxRepository.written.stream()
                .filter(record -> record.eventType().equals(StockStateChanged.TYPE))
                .map(record -> mapper.readValue(record.payload(), StockStateChanged.class))
                .toList();
    }

    @Test
    @DisplayName("le stock reserve est rendu, un fait par article")
    void thereservedStockIsGivenBackOneFactPerArticle() {
        givenReserved("order-1");

        assertThat(service.release(cancelled("order-1")))
                .isEqualTo(ReleaseStockService.Outcome.RELEASED);

        assertThat(ledger.stock).containsEntry("SKU-A", 10).containsEntry("SKU-B", 10);
        // Un evenement par article, comme a la reservation : l'atomicite est dans la
        // transaction, la granularite est dans les evenements.
        assertThat(published()).extracting(StockReleased::sku)
                .containsExactly("SKU-A", "SKU-B");
        assertThat(published()).extracting(StockReleased::quantity).containsExactly(2, 3);
        // Et la cle de partition repart sur l'ARTICLE : une commande annulee ne doit pas
        // serialiser les mouvements de stock de tout le catalogue.
        assertThat(outboxRepository.written).extracting(OutboxRecord::partitionKey)
                .containsExactly("SKU-A", "SKU-A", "SKU-B", "SKU-B");

        // P9-T10 : l'ETAT d'apres accompagne chaque delta, sur l'autre topic. Les valeurs sont
        // celles que la base rend, pas un calcul refait ici — rendre 2 a SKU-A, c'est passer de
        // (8 dispo, 2 reserves) a (10, 0).
        assertThat(outboxRepository.written).extracting(OutboxRecord::topic).containsExactly(
                Topics.INVENTORY_EVENTS, Topics.INVENTORY_STATE,
                Topics.INVENTORY_EVENTS, Topics.INVENTORY_STATE);
        assertThat(states()).extracting(StockStateChanged::sku, StockStateChanged::available,
                        StockStateChanged::reserved)
                .containsExactly(tuple("SKU-A", 10, 0), tuple("SKU-B", 10, 0));
        // La cause est celle du delta publie au meme instant : les deux records se rejoignent
        // dans la trace.
        assertThat(states()).allSatisfy(state ->
                assertThat(state.envelope().causationId()).isNotNull());
    }

    @Test
    @DisplayName("la ligne passe a RELEASED, elle n'est pas effacee")
    void thereservationIsMarkedNotDeleted() {
        givenReserved("order-1");

        service.release(cancelled("order-1"));

        // Une compensation n'est pas un rollback : la reservation a existe, d'autres commandes
        // ont pu etre refusees pendant qu'elle tenait l'article. L'histoire reste lisible.
        assertThat(ledger.find("order-1")).get()
                .extracting(Reservation::status).isEqualTo(Reservation.RELEASED);
    }

    @Test
    @DisplayName("une annulation relivree ne rend pas le stock deux fois")
    void aredeliveredCancellationDoesNotGiveBackTwice() {
        givenReserved("order-1");

        service.release(cancelled("order-1"));
        assertThat(service.release(cancelled("order-1")))
                .isEqualTo(ReleaseStockService.Outcome.ALREADY_RELEASED);

        // LE defaut que ce test garde : rendre deux fois ferait apparaitre l'article en double
        // dans l'inventaire, et rien dans le systeme ne le signalerait.
        assertThat(ledger.stock).containsEntry("SKU-A", 10).containsEntry("SKU-B", 10);
        // 4 lignes et non 2 depuis P9-T10 : un delta et un etat par article, publies une seule
        // fois. Le point du test est inchange — la seconde livraison n'ecrit rien.
        assertThat(outboxRepository.written).hasSize(4);
    }

    @Test
    @DisplayName("une rupture de stock n'a rien laisse a rendre")
    void astockOutLeftNothingToGiveBack() {
        // §5.2 : la reservation est tout ou rien, donc quand une ligne manque AUCUNE n'est
        // posee. C'est ce qui rend cette compensation-la entierement gratuite.
        lines.remember("order-2", List.of(new OrderLineSnapshot("SKU-A", 2)));
        ledger.stock.put("SKU-A", 10);
        ledger.claim(Reservation.unavailable("order-2", "SKU-A",
                Instant.parse("2026-12-20T09:00:00Z")));

        assertThat(service.release(cancelled("order-2")))
                .isEqualTo(ReleaseStockService.Outcome.NOTHING_TO_RELEASE);

        assertThat(ledger.stock).containsEntry("SKU-A", 10);
        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("une annulation sans decision de stock est MEMORISEE")
    void acancellationWithoutAnyDecisionIsRemembered() {
        // §6.4 : les deux evenements viennent de topics differents, il n'existe aucune garantie
        // d'ordre entre eux. Ignorer l'annulation reserverait ensuite du stock pour une commande
        // morte, que plus aucun evenement ne viendrait liberer.
        assertThat(service.release(cancelled("order-3")))
                .isEqualTo(ReleaseStockService.Outcome.CANCELLATION_REMEMBERED);

        assertThat(ledger.find("order-3")).get()
                .extracting(Reservation::status).isEqualTo(Reservation.CANCELLED);
        // La memoire n'est pas un fait metier : rien n'est publie.
        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("une memoire relivree ne change rien")
    void aredeliveredMemoChangesNothing() {
        service.release(cancelled("order-3"));

        assertThat(service.release(cancelled("order-3")))
                .isEqualTo(ReleaseStockService.Outcome.CANCELLATION_REMEMBERED);

        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("une decision arrivee pendant la memorisation fait reessayer")
    void adecisionLandingDuringTheMemoIsRetried() {
        // La fenetre entre la lecture et l'ecriture est etroite, pas inexistante : le thread du
        // topic des paiements peut reserver entre les deux. Le prochain passage le verra et
        // liberera — c'est a cela que servent les etages de retry.
        ledger.claimOnNextFind(() -> ledger.claim(Reservation.reserved("order-4",
                Instant.parse("2026-12-20T09:59:00Z"))));

        assertThatThrownBy(() -> service.release(cancelled("order-4")))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("order-4");

        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("les articles sont verrouilles dans l'ordre des skus")
    void thearticlesAreLockedInSkuOrder() {
        // Le meme tri que la reservation, et pour la meme raison : c'est la seule chose qui rend
        // l'interblocage impossible entre une annulation et une reservation concurrentes qui
        // touchent les memes articles.
        lines.remember("order-5", List.of(
                new OrderLineSnapshot("SKU-Z", 1),
                new OrderLineSnapshot("SKU-A", 1)));
        ledger.stock.put("SKU-A", 5);
        ledger.stock.put("SKU-Z", 5);
        ledger.reservedStock.put("SKU-A", 1);
        ledger.reservedStock.put("SKU-Z", 1);
        ledger.claim(Reservation.reserved("order-5", Instant.parse("2026-12-20T09:00:00Z")));

        service.release(cancelled("order-5"));

        assertThat(ledger.lockedInOrder).containsExactly(List.of("SKU-A", "SKU-Z"));
    }

    @Test
    @DisplayName("une reservation sans lignes connues est une panne, pas une devinette")
    void areservationWithoutLinesIsAFailure() {
        // Ne peut pas arriver : la reservation RESERVED a ete posee a partir de ces memes
        // lignes. Si elles ont disparu, le stock est deja faux — deviner la quantite a rendre
        // l'empirerait, et personne ne saurait jamais de combien.
        ledger.claim(Reservation.reserved("order-6", Instant.parse("2026-12-20T09:00:00Z")));

        assertThatThrownBy(() -> service.release(cancelled("order-6")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("order-6");
    }

    // --- doublures en memoire -------------------------------------------------------------

    private static final class InMemoryLines implements OrderLinesProjection {

        private final Map<String, List<OrderLineSnapshot>> rows = new LinkedHashMap<>();

        @Override
        public boolean remember(String orderId, List<OrderLineSnapshot> orderLines) {
            return rows.putIfAbsent(orderId, List.copyOf(orderLines)) == null;
        }

        @Override
        public List<OrderLineSnapshot> linesOf(String orderId) {
            return rows.getOrDefault(orderId, List.of());
        }
    }

    private static final class InMemoryLedger implements InventoryLedger {

        private final Map<String, Integer> stock = new TreeMap<>();
        private final Map<String, Integer> reservedStock = new TreeMap<>();
        private final Map<String, Reservation> reservations = new LinkedHashMap<>();
        private final List<List<String>> lockedInOrder = new ArrayList<>();
        private Runnable afterNextFind;

        /** Simule une ecriture concurrente glissee entre la lecture et la prise. */
        void claimOnNextFind(Runnable concurrent) {
            this.afterNextFind = concurrent;
        }

        @Override
        public Map<String, Integer> lockAvailable(List<String> skus) {
            lockedInOrder.add(List.copyOf(skus));
            Map<String, Integer> available = new LinkedHashMap<>();
            skus.forEach(sku -> available.put(sku, stock.getOrDefault(sku, 0)));
            return available;
        }

        @Override
        public StockState reserve(String sku, int quantity) {
            stock.merge(sku, -quantity, Integer::sum);
            reservedStock.merge(sku, quantity, Integer::sum);
            return stateOf(sku);
        }

        @Override
        public StockState release(String sku, int quantity) {
            stock.merge(sku, quantity, Integer::sum);
            reservedStock.merge(sku, -quantity, Integer::sum);
            return stateOf(sku);
        }

        @Override
        public List<StockState> allStock() {
            return stock.keySet().stream().map(this::stateOf).toList();
        }

        /**
         * L'etat rendu par les deux mouvements, comme le fait {@code update ... returning} en
         * base : la double ecriture (disponible et reserve) est ce que la vraie instruction fait
         * en une fois, et un faux qui n'en ferait que la moitie rendrait un etat impossible.
         */
        private StockState stateOf(String sku) {
            return new StockState(sku, stock.getOrDefault(sku, 0),
                    reservedStock.getOrDefault(sku, 0));
        }

        @Override
        public boolean markReleased(String orderId) {
            Reservation existing = reservations.get(orderId);
            if (existing == null || !existing.isReserved()) {
                return false;
            }
            reservations.put(orderId, new Reservation(orderId, Reservation.RELEASED, null,
                    existing.decidedAt()));
            return true;
        }

        @Override
        public boolean claim(Reservation reservation) {
            return reservations.putIfAbsent(reservation.orderId(), reservation) == null;
        }

        @Override
        public Optional<Reservation> find(String orderId) {
            Optional<Reservation> found = Optional.ofNullable(reservations.get(orderId));
            if (afterNextFind != null) {
                Runnable concurrent = afterNextFind;
                afterNextFind = null;
                concurrent.run();
            }
            return found;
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
