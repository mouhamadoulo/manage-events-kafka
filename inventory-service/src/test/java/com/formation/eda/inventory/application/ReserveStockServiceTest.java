package com.formation.eda.inventory.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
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
 * La reservation de stock : tout ou rien par commande, faits par article.
 *
 * <p>Trois comportements sont verifies ici, et aucun n'est evident :
 * <ul>
 *   <li>une commande de n lignes produit n evenements, un par article, mais <b>une seule</b>
 *       decision ;
 *   <li>une seule ligne manquante annule <b>toute</b> la reservation et ne publie qu'un
 *       {@code StockUnavailable} — il n'y a donc jamais de reservation partielle a liberer ;
 *   <li>un {@code PaymentAuthorized} arrive <b>avant</b> l'{@code OrderPlaced} qui le cause ne
 *       doit ni echouer definitivement ni etre ignore : les deux evenements viennent de topics
 *       differents, et il n'existe aucune garantie d'ordre entre eux
 *       ({@code docs/saga-commande.md} §6.1).
 * </ul>
 */
class ReserveStockServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemoryLines lines = new InMemoryLines();
    private final InMemoryLedger ledger = new InMemoryLedger();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());

    private final ReserveStockService service = new ReserveStockService(
            lines,
            ledger,
            outbox,
            Clock.fixed(Instant.parse("2026-12-19T10:00:00Z"), ZoneOffset.UTC));

    private static PaymentAuthorized paymentFor(String orderId, List<OrderLine> orderLines) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7", orderLines, "EUR");
        return PaymentAuthorized.causedBy(placed.envelope(), orderId, "customer-7",
                placed.totalAmount(), "EUR", "auth-1");
    }

    private static List<OrderLine> twoLines() {
        return List.of(
                new OrderLine("SKU-A", 2, new BigDecimal("10.00")),
                new OrderLine("SKU-B", 3, new BigDecimal("5.00")));
    }

    private List<String> publishedTypes() {
        return outboxRepository.written.stream().map(OutboxRecord::eventType).toList();
    }

    /** Les etats publies sur le topic compacte, dans l'ordre (P9-T10). */
    private List<StockStateChanged> states() {
        return outboxRepository.written.stream()
                .filter(record -> record.eventType().equals(StockStateChanged.TYPE))
                .map(record -> mapper.readValue(record.payload(), StockStateChanged.class))
                .toList();
    }

    @Test
    @DisplayName("deux lignes servies : une decision, deux StockReserved")
    void twoLinesReservedProduceTwoFacts() {
        lines.remember("order-1", List.of(
                new OrderLineSnapshot("SKU-A", 2), new OrderLineSnapshot("SKU-B", 3)));
        ledger.stock.put("SKU-A", 10);
        ledger.stock.put("SKU-B", 10);

        ReserveStockService.Outcome outcome =
                service.reserve(paymentFor("order-1", twoLines()));

        assertThat(outcome).isEqualTo(ReserveStockService.Outcome.RESERVED);
        assertThat(ledger.stock).containsEntry("SKU-A", 8).containsEntry("SKU-B", 7);
        // Un DELTA et un ETAT par article depuis P9-T10, dans cet ordre : le mouvement d'abord,
        // l'etat qui en resulte ensuite. Les deux dans la MEME transaction que la decision.
        assertThat(publishedTypes()).containsExactly(
                StockReserved.TYPE, StockStateChanged.TYPE,
                StockReserved.TYPE, StockStateChanged.TYPE);

        // Chaque fait porte la cle de SON article : trois lignes partiraient sur jusqu'a trois
        // partitions, et c'est pour cela qu'order-service devra COMPTER (§6.2). Sur le topic
        // compacte, cette meme cle est en plus la cle de COMPACTION.
        assertThat(outboxRepository.written.stream().map(OutboxRecord::partitionKey).toList())
                .containsExactly("SKU-A", "SKU-A", "SKU-B", "SKU-B");
        // Deux topics, et c'est le point de la tache : les deltas en retention par duree, les
        // etats en compaction. Les melanger detruirait l'un des deux.
        assertThat(outboxRepository.written).extracting(OutboxRecord::topic).containsExactly(
                Topics.INVENTORY_EVENTS, Topics.INVENTORY_STATE,
                Topics.INVENTORY_EVENTS, Topics.INVENTORY_STATE);

        // L'etat publie est celui que la base rend apres le mouvement, pas un calcul refait ici.
        assertThat(states()).extracting(StockStateChanged::sku, StockStateChanged::available,
                        StockStateChanged::reserved)
                .containsExactly(tuple("SKU-A", 8, 2), tuple("SKU-B", 7, 3));

        StockReserved first =
                mapper.readValue(outboxRepository.written.getFirst().payload(), StockReserved.class);
        assertThat(first.orderId()).isEqualTo("order-1");
        assertThat(first.quantity()).isEqualTo(2);
    }

    @Test
    @DisplayName("une ligne manquante : aucune reservation, un seul StockUnavailable")
    void aSingleMissingLineCancelsEverything() {
        lines.remember("order-2", List.of(
                new OrderLineSnapshot("SKU-A", 2), new OrderLineSnapshot("SKU-B", 3)));
        ledger.stock.put("SKU-A", 10);
        ledger.stock.put("SKU-B", 1);

        ReserveStockService.Outcome outcome =
                service.reserve(paymentFor("order-2", twoLines()));

        assertThat(outcome).isEqualTo(ReserveStockService.Outcome.UNAVAILABLE);
        // RIEN n'a bouge, pas meme la ligne qui aurait pu etre servie. C'est ce qui garantit
        // qu'il n'y a jamais de reservation partielle a liberer sur ce chemin (§5.2).
        assertThat(ledger.stock).containsEntry("SKU-A", 10).containsEntry("SKU-B", 1);
        assertThat(publishedTypes()).containsExactly(StockUnavailable.TYPE);

        StockUnavailable fact =
                mapper.readValue(outboxRepository.written.getFirst().payload(), StockUnavailable.class);
        assertThat(fact.sku()).isEqualTo("SKU-B");
        assertThat(fact.requested()).isEqualTo(3);
        assertThat(fact.available()).isEqualTo(1);
    }

    @Test
    @DisplayName("un article inconnu du stock est une rupture, pas une panne")
    void anUnknownSkuIsAShortage() {
        lines.remember("order-3", List.of(new OrderLineSnapshot("SKU-INCONNU", 1)));

        assertThat(service.reserve(paymentFor("order-3",
                List.of(new OrderLine("SKU-INCONNU", 1, new BigDecimal("10.00"))))))
                .isEqualTo(ReserveStockService.Outcome.UNAVAILABLE);

        StockUnavailable fact =
                mapper.readValue(outboxRepository.written.getFirst().payload(), StockUnavailable.class);
        assertThat(fact.available()).isZero();
    }

    @Test
    @DisplayName("PaymentAuthorized arrive avant OrderPlaced : on attend, on n'invente pas")
    void anEarlyPaymentWaitsForItsOrder() {
        // Aucun OrderPlaced memorise pour cette commande : les deux evenements viennent de topics
        // differents, donc rien ne garantit leur ordre (§6.1).
        //
        // WHY lever une exception RETRYABLE : sortir normalement perdrait l'evenement en silence
        // (la marque d'idempotence est posee avant le traitement), et le classer non-retryable
        // l'enverrait en DLT alors que rien n'est casse. Les etages .retry-1 / .retry-2 sont
        // exactement la machinerie qui convient : attendre, puis reessayer.
        assertThatThrownBy(() -> service.reserve(paymentFor("order-4", twoLines())))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("order-4");

        assertThat(outboxRepository.written).isEmpty();
        assertThat(ledger.reservations).isEmpty();
    }

    @Test
    @DisplayName("deuxieme passage du meme PaymentAuthorized : aucun second mouvement")
    void theSecondDeliveryChangesNothing() {
        lines.remember("order-5", List.of(new OrderLineSnapshot("SKU-A", 2)));
        ledger.stock.put("SKU-A", 10);
        PaymentAuthorized payment = paymentFor("order-5",
                List.of(new OrderLine("SKU-A", 2, new BigDecimal("10.00"))));

        service.reserve(payment);
        ReserveStockService.Outcome second = service.reserve(payment);

        // Le stock est la ressource la plus sensible de la saga : une double reservation le fait
        // disparaitre sans qu'aucune commande ne l'explique. processed_event ne suffit pas (sa
        // fenetre se purge, et un rejeu depuis la DLT la contourne) : c'est la ligne de
        // reservation qui tranche, pour toujours.
        assertThat(second).isEqualTo(ReserveStockService.Outcome.ALREADY_DECIDED);
        assertThat(ledger.stock).containsEntry("SKU-A", 8);
        // Le delta et l'etat du PREMIER passage, et rien de plus : la seconde livraison n'ecrit
        // aucune des deux lignes. Sur un topic compacte, un etat republie a l'identique ne
        // fausserait rien — mais il ferait croire a un mouvement.
        assertThat(publishedTypes())
                .containsExactly(StockReserved.TYPE, StockStateChanged.TYPE);
    }

    @Test
    @DisplayName("les articles sont verrouilles dans l'ordre du sku")
    void articlesAreLockedInSkuOrder() {
        lines.remember("order-6", List.of(
                new OrderLineSnapshot("SKU-Z", 1), new OrderLineSnapshot("SKU-A", 1)));
        ledger.stock.put("SKU-Z", 5);
        ledger.stock.put("SKU-A", 5);

        service.reserve(paymentFor("order-6", List.of(
                new OrderLine("SKU-Z", 1, new BigDecimal("10.00")),
                new OrderLine("SKU-A", 1, new BigDecimal("10.00")))));

        // WHY cet ordre : deux commandes qui partagent deux articles et les verrouillent en sens
        // inverse se bloquent mutuellement. Postgres detecte l'interblocage et en tue une — donc
        // une commande part en retry pour une raison qui n'a rien a voir avec le stock. Verrouiller
        // toujours dans le meme ordre rend l'interblocage IMPOSSIBLE, au lieu de le rendre rare.
        assertThat(ledger.lockedInOrder).containsExactly(List.of("SKU-A", "SKU-Z"));
    }

    /** Projection des lignes, en memoire. */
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

    @Test
    @DisplayName("une commande deja annulee ne reserve rien")
    void analreadyCancelledOrderReservesNothing() {
        // §6.4 : l'annulation d'une commande expiree a devance le PaymentAuthorized reste dans
        // un etage de retry. La memoire occupe la ligne de la commande, donc c'est la CLE
        // PRIMAIRE qui refuse la reservation — aucune verification prealable n'a ete ajoutee a
        // ce service, et c'est tout l'interet : pas de fenetre entre lire et ecrire.
        lines.remember("order-annulee", List.of(new OrderLineSnapshot("SKU-A", 2)));
        ledger.stock.put("SKU-A", 10);
        ledger.rememberCancellation("order-annulee", Instant.parse("2026-12-20T10:00:00Z"));

        assertThat(service.reserve(paymentFor("order-annulee",
                List.of(new OrderLine("SKU-A", 2, new BigDecimal("10.00"))))))
                .isEqualTo(ReserveStockService.Outcome.ALREADY_DECIDED);

        // Et surtout : le stock n'a pas bouge.
        assertThat(ledger.stock).containsEntry("SKU-A", 10);
        assertThat(outboxRepository.written).isEmpty();
    }

    /** Stock et reservations, en memoire. */
    private static final class InMemoryLedger implements InventoryLedger {

        private final Map<String, Integer> stock = new TreeMap<>();
        private final Map<String, Integer> reservedStock = new TreeMap<>();
        private final Map<String, Reservation> reservations = new LinkedHashMap<>();
        private final List<List<String>> lockedInOrder = new ArrayList<>();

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
            return Optional.ofNullable(reservations.get(orderId));
        }
    }

    /** Outbox en memoire : seules les deux methodes utilisees a l'ecriture sont implementees. */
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
