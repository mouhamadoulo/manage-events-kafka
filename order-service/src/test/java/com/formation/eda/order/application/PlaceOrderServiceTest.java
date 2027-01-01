package com.formation.eda.order.application;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.infrastructure.persistence.OrderEntity;
import com.formation.eda.order.domain.RequestedLine;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le cas d'usage se teste sans broker ET sans base : c'est l'interet d'avoir sorti la
 * publication derriere un port et l'ecriture derriere un repository.
 *
 * <p>Ce que ce test ne peut PAS prouver : que les deux ecritures partagent une transaction.
 * Cela demande un vrai gestionnaire de transactions et une vraie base — c'est
 * {@code SingleTransactionIT}.
 */
@ExtendWith(InTransaction.class)
class PlaceOrderServiceTest {

    private final CapturingOutbox outbox = new CapturingOutbox();
    private final CapturingOrders orders = new CapturingOrders();
    private final InMemoryOrderHistory history = new InMemoryOrderHistory();
    private final PlaceOrderService service = new PlaceOrderService(
            orders,
            new OutboxWriter(outbox, JsonMapper.builder().build(),
                    TracePropagation.disabled()),
            history.appender(),
            new InMemoryProductCatalog()
                    .withProduct("SKU-1", "10.00", "EUR"));

    @Test
    @DisplayName("ecrit la commande et son evenement, cle = orderId")
    void writesTheOrderAndItsEventKeyedByOrderId() {
        var placed = service.placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-1", 2)),
                "EUR",
                OrderChannel.WEB);

        assertThat(orders.saved).hasSize(1);
        assertThat(orders.saved.get(0).getOrderId()).isEqualTo(placed.orderId());
        assertThat(orders.saved.get(0).getTotalAmount()).isEqualByComparingTo("20.00");

        OutboxRecord row = outbox.inserted.get(0);
        assertThat(row.topic()).isEqualTo("shop.order.events.v1");
        assertThat(row.eventType()).isEqualTo("OrderPlaced");
        // La cle est l'orderId, pas le customerId : l'ordre est garanti par commande.
        assertThat(row.partitionKey()).isEqualTo(placed.orderId());
        assertThat(row.eventId()).isEqualTo(placed.eventId());
        assertThat(row.aggregateId()).isEqualTo(placed.orderId());
        assertThat(row.aggregateSequence()).isEqualTo(1L);
    }

    @Test
    @DisplayName("deux commandes du meme client recoivent deux orderId distincts")
    void eachOrderGetsItsOwnIdentity() {
        List<RequestedLine> lines = List.of(new RequestedLine("SKU-1", 1));

        var first = service.placeOrder("customer-7", lines, "EUR", OrderChannel.WEB);
        var second = service.placeOrder("customer-7", lines, "EUR", OrderChannel.WEB);

        assertThat(first.orderId()).isNotEqualTo(second.orderId());
        // Consequence : deux commandes du meme client sont deux agregats, donc chacune demarre
        // sa propre sequence a 1 et elles peuvent partir sur deux partitions differentes.
        // L'ordre n'est garanti que par commande.
        assertThat(first.outboxSequence()).isEqualTo(1L);
        assertThat(second.outboxSequence()).isEqualTo(1L);
    }

    static final class CapturingOutbox implements OutboxRepository {
        final List<OutboxRecord> inserted = new ArrayList<>();
        private final Map<String, Long> sequences = new HashMap<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            return sequences.merge(aggregateId, 1L, Long::sum);
        }

        @Override
        public long insert(OutboxRecord record) {
            inserted.add(record);
            return inserted.size();
        }

        @Override
        public OptionalLong lastPublishedSequence(String aggregateId) {
            return OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            // Ce double ne sert qu'a l'ECRITURE : la lecture est testee par
            // OutboxPublisherTest, avec son propre double.
            throw new UnsupportedOperationException();
        }
    }

    static final class CapturingOrders implements OrderRepository {
        final List<OrderEntity> saved = new ArrayList<>();

        @Override
        public <S extends OrderEntity> S save(S entity) {
            saved.add(entity);
            return entity;
        }

        @Override
        public <S extends OrderEntity> Iterable<S> saveAll(Iterable<S> entities) {
            entities.forEach(this::save);
            return entities;
        }

        @Override
        public Optional<OrderEntity> findById(String id) {
            return saved.stream().filter(o -> o.getOrderId().equals(id)).findFirst();
        }

        @Override
        public boolean existsById(String id) {
            return findById(id).isPresent();
        }

        @Override
        public Iterable<OrderEntity> findAll() {
            return saved;
        }

        @Override
        public Iterable<OrderEntity> findAllById(Iterable<String> ids) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long count() {
            return saved.size();
        }

        @Override
        public void deleteById(String id) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void delete(OrderEntity entity) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteAllById(Iterable<? extends String> ids) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteAll(Iterable<? extends OrderEntity> entities) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteAll() {
            saved.clear();
        }
    }
}
