package com.formation.eda.kafka.outbox;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Ce que le publisher pose VRAIMENT sur le {@code ProducerRecord} (P6-T8).
 *
 * <p>WHY ce test alors que {@link KafkaEventPublisherHeadersTest} existe deja : celui-la
 * compare des <b>constantes</b> entre elles. Il resterait vert si {@code send()} ne posait
 * aucun header — ce qui est le defaut le plus plausible, puisqu'un header absent ne provoque
 * aucune erreur : la deduplication cesse, l'aiguillage par {@code eventType} tombe sur son
 * repli, et la trace de la saga disparait, le tout <b>en silence</b>. Nulle part ailleurs dans
 * le depot une assertion ne regardait le record produit.
 */
class KafkaEventPublisherRecordTest {

    private KafkaTemplate<String, Object> template;
    private KafkaEventPublisher publisher;
    private ArgumentCaptor<ProducerRecord<String, Object>> captor;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        template = mock(KafkaTemplate.class);
        captor = ArgumentCaptor.forClass(ProducerRecord.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, Object> record = invocation.getArgument(0);
            return CompletableFuture.completedFuture(new SendResult<>(record, metadata(record)));
        });
        publisher = new KafkaEventPublisher(template);
    }

    @Test
    @DisplayName("un evenement racine part avec trois headers de contrat, sans causationId")
    void aRootEventCarriesThreeContractHeaders() {
        OrderPlaced placed = orderPlaced();

        publisher.publish("shop.order.events.v1", placed);

        Map<String, String> headers = capturedHeaders();
        assertThat(headers).containsOnlyKeys(
                EventHeaders.EVENT_ID, EventHeaders.EVENT_TYPE, EventHeaders.CORRELATION_ID);
        assertThat(headers.get(EventHeaders.EVENT_ID))
                .isEqualTo(placed.envelope().eventId().toString());
        assertThat(headers.get(EventHeaders.EVENT_TYPE)).isEqualTo(OrderPlaced.TYPE);
        assertThat(headers.get(EventHeaders.CORRELATION_ID))
                .isEqualTo(placed.envelope().correlationId());
    }

    @Test
    @DisplayName("un evenement consecutif porte en plus le causationId de sa cause")
    void aCausedEventAlsoCarriesItsCausationId() {
        OrderPlaced placed = orderPlaced();
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                placed.envelope(), placed.orderId(), placed.customerId(),
                new BigDecimal("35.00"), "EUR", "auth-1");

        publisher.publish("shop.payment.events.v1", authorized);

        Map<String, String> headers = capturedHeaders();
        assertThat(headers).containsOnlyKeys(
                EventHeaders.EVENT_ID, EventHeaders.EVENT_TYPE,
                EventHeaders.CORRELATION_ID, EventHeaders.CAUSATION_ID);
        assertThat(headers.get(EventHeaders.CAUSATION_ID))
                .isEqualTo(placed.envelope().eventId().toString());
        // Meme affaire : le correlationId du producteur est celui de la cause.
        assertThat(headers.get(EventHeaders.CORRELATION_ID))
                .isEqualTo(placed.envelope().correlationId());
    }

    /**
     * Le seul evenement non racine sans cause (P6-T7). Le header doit etre ABSENT, pas vide :
     * une chaine vide se lirait « cause inconnue » et ferait chercher un evenement qui n'existe
     * pas. C'est aussi ce qui permet au filtre « header absent » d'isoler les debuts de trace.
     */
    @Test
    @DisplayName("une expiration part sans header causationId, pas avec un header vide")
    void anExpiryCarriesNoCausationHeaderAtAll() {
        OrderPlaced placed = orderPlaced();
        OrderCancelled expired = OrderCancelled.byTimeout(
                placed.envelope().correlationId(), placed.orderId(), placed.customerId(),
                "expiree apres 15 minutes en PENDING_STOCK");

        publisher.publish("shop.order.events.v1", expired);

        Map<String, String> headers = capturedHeaders();
        assertThat(headers).doesNotContainKey(EventHeaders.CAUSATION_ID);
        assertThat(headers.get(EventHeaders.CORRELATION_ID))
                .isEqualTo(placed.envelope().correlationId());
    }

    @Test
    @DisplayName("la cle du record est la cle de partition de l'evenement, et la partition reste au partitioner")
    void theRecordKeyIsThePartitionKeyAndThePartitionIsLeftToThePartitioner() {
        OrderPlaced placed = orderPlaced();

        publisher.publish("shop.order.events.v1", placed);

        ProducerRecord<String, Object> record = captured();
        assertThat(record.key()).isEqualTo(placed.partitionKey());
        assertThat(record.partition()).isNull();
        assertThat(record.topic()).isEqualTo("shop.order.events.v1");
        // Le payload part en OBJET : c'est le serialiseur Confluent qui le met en octets, pas
        // le publisher. Un record porteur de bytes ici voudrait dire que la validation de
        // schema a ete court-circuitee.
        assertThat(record.value()).isSameAs(placed);
    }

    @Test
    @DisplayName("les valeurs de headers sont en UTF-8")
    void headerValuesAreUtf8() {
        OrderPlaced placed = orderPlaced();

        publisher.publish("shop.order.events.v1", placed);

        Header header = captured().headers().lastHeader(EventHeaders.EVENT_TYPE);
        assertThat(header.value()).isEqualTo(OrderPlaced.TYPE.getBytes(StandardCharsets.UTF_8));
    }

    private Map<String, String> capturedHeaders() {
        return StreamSupport.stream(captured().headers().spliterator(), false)
                .collect(Collectors.toMap(Header::key,
                        header -> new String(header.value(), StandardCharsets.UTF_8)));
    }

    private ProducerRecord<String, Object> captured() {
        org.mockito.Mockito.verify(template).send(captor.capture());
        return captor.getValue();
    }

    private static RecordMetadata metadata(ProducerRecord<String, Object> record) {
        return new RecordMetadata(new TopicPartition(record.topic(), 0), 0L, 0, 0L, 0, 0);
    }

    private static OrderPlaced orderPlaced() {
        return OrderPlaced.of("order-7f3c", "customer-42",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00"))), "EUR");
    }

    /** Un rappel que l'enveloppe du payload et les headers disent la meme chose. */
    @Test
    @DisplayName("les headers repetent exactement l'enveloppe du payload")
    void headersRepeatTheEnvelopeOfThePayload() {
        OrderPlaced placed = orderPlaced();
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                placed.envelope(), placed.orderId(), placed.customerId(),
                new BigDecimal("35.00"), "EUR", "auth-1");

        publisher.publish("shop.payment.events.v1", authorized);

        EventEnvelope envelope = authorized.envelope();
        Map<String, String> headers = capturedHeaders();
        assertThat(headers.get(EventHeaders.EVENT_ID)).isEqualTo(envelope.eventId().toString());
        assertThat(headers.get(EventHeaders.EVENT_TYPE)).isEqualTo(envelope.eventType());
        assertThat(headers.get(EventHeaders.CORRELATION_ID)).isEqualTo(envelope.correlationId());
        assertThat(headers.get(EventHeaders.CAUSATION_ID)).isEqualTo(envelope.causationId());
    }
}
