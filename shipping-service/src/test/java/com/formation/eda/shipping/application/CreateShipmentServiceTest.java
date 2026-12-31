package com.formation.eda.shipping.application;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.Shipment;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La creation d'expedition : un evenement, apres n reponses de stock.
 *
 * <p>C'est le premier traitement de la saga qui naisse d'un <b>comptage</b>, et tout ce qui est
 * verifie ici en decoule :
 * <ul>
 *   <li>une commande de 3 articles ne s'expedie qu'au <b>troisieme</b>, quel que soit l'ordre
 *       d'arrivee ;
 *   <li>le meme article relivre ne fait <b>pas</b> avancer le compte — c'est le piege §6.2, et un
 *       compteur incremente le manquerait en silence ;
 *   <li>le dernier article relivre ne cree <b>pas</b> un second colis ;
 *   <li>un {@code StockReserved} arrive avant son {@code OrderPlaced} attend, il n'echoue pas.
 * </ul>
 */
class CreateShipmentServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemoryOrders orders = new InMemoryOrders();
    private final InMemoryReservations reservations = new InMemoryReservations();
    private final InMemoryShipments shipments = new InMemoryShipments();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());

    private final CreateShipmentService service = new CreateShipmentService(
            orders,
            reservations,
            shipments,
            outbox,
            Clock.fixed(Instant.parse("2026-12-19T10:00:00Z"), ZoneOffset.UTC));

    /** Un {@code StockReserved} tel qu'{@code inventory-service} le publie, causalite comprise. */
    private static StockReserved reservedFor(String orderId, String sku, int quantity) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine(sku, quantity, new BigDecimal("10.00"))), "EUR");
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(placed.envelope(), orderId,
                "customer-7", placed.totalAmount(), "EUR", "auth-1");
        return StockReserved.causedBy(authorized.envelope(), orderId, sku, quantity);
    }

    private List<String> publishedTypes() {
        return outboxRepository.written.stream().map(OutboxRecord::eventType).toList();
    }

    @Test
    @DisplayName("trois articles : l'expedition nait au troisieme, pas avant")
    void theShipmentIsBornAtTheLastArticle() {
        orders.remember("order-1", Set.of("SKU-A", "SKU-B", "SKU-C"));

        assertThat(service.onStockReserved(reservedFor("order-1", "SKU-B", 1)))
                .isEqualTo(CreateShipmentService.Outcome.WAITING);
        assertThat(service.onStockReserved(reservedFor("order-1", "SKU-A", 2)))
                .isEqualTo(CreateShipmentService.Outcome.WAITING);
        // Les articles arrivent dans un ordre quelconque : ils viennent de jusqu'a trois
        // partitions differentes. Seul le dernier declenche, quel qu'il soit.
        assertThat(service.onStockReserved(reservedFor("order-1", "SKU-C", 1)))
                .isEqualTo(CreateShipmentService.Outcome.CREATED);

        assertThat(publishedTypes()).containsExactly(ShipmentCreated.TYPE);
        assertThat(outboxRepository.written.getFirst().topic()).isEqualTo(Topics.SHIPPING_EVENTS);
        // La cle redevient la commande : on expedie une commande, pas un article.
        assertThat(outboxRepository.written.getFirst().partitionKey()).isEqualTo("order-1");

        ShipmentCreated created = mapper.readValue(
                outboxRepository.written.getFirst().payload(), ShipmentCreated.class);
        assertThat(created.shipmentId()).isEqualTo("ship-order-1");
        assertThat(created.carrier()).isEqualTo(Shipment.DEFAULT_CARRIER);
        assertThat(created.trackingNumber()).isEqualTo("TRK-1");
    }

    @Test
    @DisplayName("le meme article relivre ne fait pas avancer le compte")
    void aRedeliveredArticleDoesNotAdvanceTheCount() {
        // LE test de cette tache. Avec un compteur incremente, ces trois appels sur DEUX articles
        // atteindraient 3 et expedieraient une commande incomplete — et rien, nulle part, ne le
        // dirait. La livraison « au moins une fois » de Kafka rend ce scenario ordinaire.
        orders.remember("order-2", Set.of("SKU-A", "SKU-B", "SKU-C"));

        service.onStockReserved(reservedFor("order-2", "SKU-A", 1));
        service.onStockReserved(reservedFor("order-2", "SKU-A", 1));
        CreateShipmentService.Outcome outcome =
                service.onStockReserved(reservedFor("order-2", "SKU-B", 1));

        assertThat(outcome).isEqualTo(CreateShipmentService.Outcome.WAITING);
        assertThat(publishedTypes()).isEmpty();
        assertThat(shipments.find("order-2")).isEmpty();
        // Deux articles distincts notes, et non trois notes.
        assertThat(reservations.reservedSkus("order-2")).containsExactlyInAnyOrder("SKU-A", "SKU-B");
    }

    @Test
    @DisplayName("le dernier article relivre ne cree pas un second colis")
    void aRedeliveredLastArticleDoesNotCreateASecondShipment() {
        orders.remember("order-3", Set.of("SKU-A"));

        assertThat(service.onStockReserved(reservedFor("order-3", "SKU-A", 1)))
                .isEqualTo(CreateShipmentService.Outcome.CREATED);
        // Deuxieme passage du MEME evenement : la commande est complete des le premier article,
        // donc ce chemin atteint bien la creation et c'est le registre qui tranche.
        assertThat(service.onStockReserved(reservedFor("order-3", "SKU-A", 1)))
                .isEqualTo(CreateShipmentService.Outcome.ALREADY_SHIPPED);

        assertThat(publishedTypes()).containsExactly(ShipmentCreated.TYPE);
        assertThat(shipments.claimed).hasSize(1);
    }

    @Test
    @DisplayName("un StockReserved arrive avant son OrderPlaced attend, il n'echoue pas")
    void anEarlyReservationWaits() {
        // Les deux evenements viennent de topics differents : aucune garantie d'ordre (§6.1). Sans
        // la liste des articles attendus, « complete » n'a aucun sens — conclure a une commande
        // d'un seul article expedierait un colis incomplet.
        assertThatThrownBy(() -> service.onStockReserved(reservedFor("order-4", "SKU-A", 1)))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("order-4");

        // Rien n'a ete ecrit : ni note de reservation, ni colis, ni evenement. L'etage de retry
        // rejouera le record entier.
        assertThat(reservations.reservedSkus("order-4")).isEmpty();
        assertThat(shipments.find("order-4")).isEmpty();
        assertThat(outboxRepository.written).isEmpty();
    }

    @Test
    @DisplayName("un article hors commande n'empeche pas l'expedition")
    void anArticleOutsideTheOrderDoesNotBlockTheShipment() {
        // Cas tordu mais possible : un StockReserved portant un sku qui n'est pas dans la
        // commande (bug amont, ou rejeu croise). Le test dit ce qu'on fait — on le note, et on
        // regarde si les articles ATTENDUS sont tous la. Un `equals` entre ensembles bloquerait
        // l'expedition pour toujours sur un article parasite.
        orders.remember("order-5", Set.of("SKU-A"));

        service.onStockReserved(reservedFor("order-5", "SKU-INTRUS", 1));
        CreateShipmentService.Outcome outcome =
                service.onStockReserved(reservedFor("order-5", "SKU-A", 1));

        assertThat(outcome).isEqualTo(CreateShipmentService.Outcome.CREATED);
        assertThat(publishedTypes()).containsExactly(ShipmentCreated.TYPE);
    }

    @Test
    @DisplayName("la causalite retenue est le dernier StockReserved, et la correlation traverse")
    void theRetainedCauseIsTheLastReservation() {
        orders.remember("order-6", Set.of("SKU-A", "SKU-B"));
        StockReserved premier = reservedFor("order-6", "SKU-A", 1);
        StockReserved dernier = reservedFor("order-6", "SKU-B", 1);

        service.onStockReserved(premier);
        service.onStockReserved(dernier);

        ShipmentCreated created = mapper.readValue(
                outboxRepository.written.getFirst().payload(), ShipmentCreated.class);
        EventEnvelope envelope = created.envelope();

        // La causalite reelle est « les n reservations » ; l'enveloppe n'en porte qu'une, et c'est
        // le dernier arrive. Le choix est arbitraire, donc il est teste pour etre explicite.
        assertThat(envelope.causationId()).isEqualTo(dernier.envelope().eventId().toString());
        assertThat(envelope.correlationId()).isEqualTo(dernier.envelope().correlationId());
        assertThat(envelope.aggregateId()).isEqualTo("order-6");
    }

    // --- doublures en memoire -------------------------------------------------------------

    private static final class InMemoryOrders implements OrderScopeProjection {

        private final Map<String, Set<String>> skus = new TreeMap<>();

        @Override
        public boolean remember(String orderId, Set<String> expected) {
            return skus.putIfAbsent(orderId, new LinkedHashSet<>(expected)) == null;
        }

        @Override
        public Set<String> expectedSkus(String orderId) {
            return skus.getOrDefault(orderId, Set.of());
        }
    }

    private static final class InMemoryReservations implements ReservationLedger {

        private final Map<String, Set<String>> served = new TreeMap<>();

        @Override
        public boolean record(String orderId, String sku, int quantity) {
            return served.computeIfAbsent(orderId, key -> new LinkedHashSet<>()).add(sku);
        }

        @Override
        public Set<String> reservedSkus(String orderId) {
            return served.getOrDefault(orderId, Set.of());
        }
    }

    private static final class InMemoryShipments implements ShipmentRegistry {

        private final Map<String, Shipment> claimed = new TreeMap<>();

        @Override
        public boolean claim(Shipment shipment) {
            return claimed.putIfAbsent(shipment.orderId(), shipment) == null;
        }

        @Override
        public Optional<Shipment> find(String orderId) {
            return Optional.ofNullable(claimed.get(orderId));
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
