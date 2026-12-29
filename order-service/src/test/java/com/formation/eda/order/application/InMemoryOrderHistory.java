package com.formation.eda.order.application;

import com.formation.eda.order.domain.AppendOutcome;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSnapshot;
import com.formation.eda.order.domain.OrderSnapshotStore;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.infrastructure.persistence.JacksonOrderEventDecoder;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * L'event store, la projection et les photographies en memoire, plus l'appender qui les compose.
 *
 * <p>Factorise ici parce que quatre tests unitaires en ont besoin : celui de l'appender lui-meme,
 * et les trois services qui ecrivent l'histoire. Les recopier aurait fait quatre doublures a tenir
 * en phase — et une doublure qui derive de la vraie implementation est pire qu'absente, puisqu'elle
 * fait passer des tests sur un comportement qui n'existe plus.
 *
 * <p>Les doublures reproduisent les DEUX proprietes dont depend le code teste, et rien d'autre : la
 * cle primaire {@code (aggregate_id, sequence)} de l'event store, et la garde monotone
 * {@code version <} de la projection. Tout le reste est une {@code HashMap}.
 */
final class InMemoryOrderHistory {

    private final FakeEventStore events = new FakeEventStore();
    private final FakeSummaries summaries = new FakeSummaries();
    private final FakeSnapshots snapshots = new FakeSnapshots();

    private final OrderEventAppender appender = new OrderEventAppender(
            events,
            new OrderProjector(
                    new EventSourcedOrders(events,
                            new JacksonOrderEventDecoder(JsonMapper.builder().build()),
                            snapshots),
                    summaries),
            JsonMapper.builder().build());

    OrderEventAppender appender() {
        return appender;
    }

    /** L'histoire d'un agregat, triee par sequence. */
    List<OrderEventRecord> historyOf(String aggregateId) {
        return events.load(aggregateId);
    }

    /** Les types d'evenements de l'histoire d'un agregat, dans l'ordre. */
    List<String> eventTypesOf(String aggregateId) {
        return events.load(aggregateId).stream().map(OrderEventRecord::eventType).toList();
    }

    int totalEvents() {
        return events.rows.size();
    }

    Optional<OrderSummary> summaryOf(String orderId) {
        return summaries.find(orderId);
    }

    void forgetProjections() {
        summaries.rows.clear();
    }

    private static final class FakeEventStore implements OrderEventStore {

        private final List<OrderEventRecord> rows = new ArrayList<>();

        @Override
        public boolean append(OrderEventRecord event) {
            boolean taken = rows.stream().anyMatch(row ->
                    row.aggregateId().equals(event.aggregateId())
                            && row.sequence() == event.sequence());
            if (taken) {
                return false;
            }
            rows.add(event);
            return true;
        }

        @Override
        public AppendOutcome appendOrConflict(OrderEventRecord event) {
            return append(event) ? AppendOutcome.APPENDED : AppendOutcome.DUPLICATE;
        }

        @Override
        public boolean contains(String aggregateId, UUID eventId) {
            return rows.stream().anyMatch(row ->
                    row.aggregateId().equals(aggregateId) && row.eventId().equals(eventId));
        }

        @Override
        public List<OrderEventRecord> load(String aggregateId) {
            return rows.stream()
                    .filter(row -> row.aggregateId().equals(aggregateId))
                    .sorted(Comparator.comparingLong(OrderEventRecord::sequence))
                    .toList();
        }

        @Override
        public List<OrderEventRecord> loadFrom(String aggregateId, long afterSequence) {
            return load(aggregateId).stream()
                    .filter(row -> row.sequence() > afterSequence)
                    .toList();
        }

        @Override
        public long lastSequence(String aggregateId) {
            return load(aggregateId).stream()
                    .mapToLong(OrderEventRecord::sequence)
                    .max()
                    .orElse(0);
        }

        @Override
        public List<String> aggregateIds(int limit) {
            return rows.stream().map(OrderEventRecord::aggregateId).distinct().limit(limit).toList();
        }
    }

    private static final class FakeSummaries implements OrderSummaryStore {

        private final Map<String, OrderSummary> rows = new HashMap<>();

        @Override
        public boolean save(OrderSummary summary) {
            OrderSummary current = rows.get(summary.orderId());
            if (current != null && current.version() >= summary.version()) {
                return false;
            }
            rows.put(summary.orderId(), summary);
            return true;
        }

        @Override
        public Optional<OrderSummary> find(String orderId) {
            return Optional.ofNullable(rows.get(orderId));
        }

        @Override
        public int clear() {
            int size = rows.size();
            rows.clear();
            return size;
        }

        @Override
        public int count() {
            return rows.size();
        }
    }

    private static final class FakeSnapshots implements OrderSnapshotStore {

        private final Map<String, OrderSnapshot> rows = new HashMap<>();

        @Override
        public void save(String aggregateId, OrderSnapshot snapshot) {
            rows.put(aggregateId, snapshot);
        }

        @Override
        public Optional<OrderSnapshot> find(String aggregateId) {
            return Optional.ofNullable(rows.get(aggregateId));
        }

        @Override
        public int clear() {
            int size = rows.size();
            rows.clear();
            return size;
        }
    }
}
