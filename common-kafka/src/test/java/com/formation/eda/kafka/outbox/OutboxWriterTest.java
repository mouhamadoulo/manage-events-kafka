package com.formation.eda.kafka.outbox;

import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L'écriture dans l'outbox, sans base : ce qui est testé ici est <b>ce qui est stocké</b>, et
 * surtout la séquence attribuée. Le fait que l'écriture partage la transaction de l'état est
 * vérifié par {@code SingleTransactionIT}, qui a besoin d'un vrai Postgres.
 */
class OutboxWriterTest {

    private static final String TOPIC = "shop.order.events.v1";

    private final ObjectMapper mapper = JsonMapper.builder().build();
    private FakeRepository repository;
    private OutboxWriter writer;

    @BeforeEach
    void setUp() {
        repository = new FakeRepository();
        writer = new OutboxWriter(repository, mapper,
                    TracePropagation.disabled());
    }

    @Test
    @DisplayName("le premier evenement d'un agregat recoit la sequence 1")
    void theFirstEventOfAnAggregateGetsSequenceOne() {
        assertThat(writer.write(TOPIC, orderPlaced("order-1"))).isEqualTo(1L);
    }

    @Test
    @DisplayName("le second evenement du meme agregat recoit la sequence 2")
    void theSecondEventOfAnAggregateGetsSequenceTwo() {
        writer.write(TOPIC, orderPlaced("order-1"));

        assertThat(writer.write(TOPIC, orderPlaced("order-1"))).isEqualTo(2L);
    }

    @Test
    @DisplayName("deux agregats ont chacun leur propre sequence")
    void twoAggregatesEachHaveTheirOwnSequence() {
        assertThat(writer.write(TOPIC, orderPlaced("order-1"))).isEqualTo(1L);
        assertThat(writer.write(TOPIC, orderPlaced("order-2"))).isEqualTo(1L);
    }

    @Test
    @DisplayName("le payload est l'evenement en JSON, sans enveloppe technique ajoutee")
    void thePayloadIsTheEventAsJson() {
        OrderPlaced event = orderPlaced("order-1");

        writer.write(TOPIC, event);

        String payload = repository.inserted.get(0).payload();
        // Le schema JSON est FERME (additionalProperties: false) : un champ technique ajoute
        // ici serait refuse a la publication, apres le commit — donc sous la forme d'une ligne
        // en quarantaine, pas d'une erreur a l'ecriture.
        assertThat(payload).contains("\"orderId\":\"order-1\"");
        assertThat(payload).contains("\"eventType\":\"OrderPlaced\"");
        assertThat(payload).doesNotContain("aggregateSequence");
        assertThat(payload).doesNotContain("\"root\"");
    }

    @Test
    @DisplayName("la cle de partition est stockee et non recalculee")
    void thePartitionKeyIsStoredAndNotRecomputed() {
        OrderPlaced event = orderPlaced("order-1");

        writer.write(TOPIC, event);

        // WHY: DomainEvent.partitionKey() est une methode. Si sa regle change, les lignes deja
        // ecrites doivent partir sur la partition decidee a l'ECRITURE — sinon l'ordre par
        // agregat casse au deploiement.
        assertThat(repository.inserted.get(0).partitionKey()).isEqualTo(event.partitionKey());
    }

    @Test
    @DisplayName("les headers de contrat sont stockes en colonnes")
    void theContractHeadersAreStoredAsColumns() {
        OrderPlaced event = orderPlaced("order-1");

        writer.write(TOPIC, event);

        OutboxRecord row = repository.inserted.get(0);
        assertThat(row.eventId()).isEqualTo(event.envelope().eventId());
        assertThat(row.correlationId()).isEqualTo(event.envelope().correlationId());
        assertThat(row.eventType()).isEqualTo("OrderPlaced");
        assertThat(row.topic()).isEqualTo(TOPIC);
    }

    private static OrderPlaced orderPlaced(String orderId) {
        return new OrderPlaced(
                com.formation.eda.events.EventEnvelope.root("OrderPlaced", orderId, 1),
                orderId, "customer-1",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("9.90"))),
                new BigDecimal("9.90"), "EUR",
                com.formation.eda.events.order.OrderChannel.WEB);
    }

    /** Le vrai repository est teste contre Postgres par OutboxSchemaIT et SingleTransactionIT. */
    private static final class FakeRepository implements OutboxRepository {

        private final List<OutboxRecord> inserted = new ArrayList<>();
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
}
