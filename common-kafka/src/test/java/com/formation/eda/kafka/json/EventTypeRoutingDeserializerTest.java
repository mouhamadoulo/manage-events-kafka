package com.formation.eda.kafka.json;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.events.EventTypeRegistry;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Un topic metier porte plusieurs types d'evenements des la phase 6, et
 * {@code json.value.type} n'en designe qu'un.
 *
 * <p>C'est la limite que P6-T2 avait notee et que P6-T3 rencontre : {@code inventory-service}
 * lit {@code shop.payment.events.v1}, qui porte {@code PaymentAuthorized} <b>et</b>
 * {@code PaymentDeclined}. Avec une seule classe configuree, le second arriverait au
 * deserialiseur comme un {@code PaymentAuthorized} ampute de son {@code authorizationId} : le
 * constructeur compact leverait, le record partirait en DLT, et on appellerait « panne » un
 * evenement parfaitement valide.
 */
class EventTypeRoutingDeserializerTest {

    private static final String SCOPE = "phase6-routing";
    private static final String REGISTRY_URL = "mock://" + SCOPE;
    private static final String ORDER_TOPIC = "shop.order.events.v1";
    private static final String PAYMENT_TOPIC = "shop.payment.events.v1";

    private final SchemaCatalog catalog = new SchemaCatalog();
    private SchemaRegistryClient registry;

    @BeforeEach
    void registerContracts() throws Exception {
        registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register(ORDER_TOPIC + "-OrderPlaced", catalog.schemaFor("OrderPlaced"));
        registry.register(PAYMENT_TOPIC + "-PaymentAuthorized", catalog.schemaFor("PaymentAuthorized"));
        registry.register(PAYMENT_TOPIC + "-PaymentDeclined", catalog.schemaFor("PaymentDeclined"));
    }

    @AfterEach
    void clean() {
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private EventJsonSchemaSerializer serializer() {
        EventJsonSchemaSerializer serializer = new EventJsonSchemaSerializer();
        serializer.configure(Map.of("schema.registry.url", REGISTRY_URL), false);
        return serializer;
    }

    private EventTypeRoutingDeserializer deserializer() {
        EventTypeRoutingDeserializer deserializer = new EventTypeRoutingDeserializer();
        deserializer.configure(Map.of("schema.registry.url", REGISTRY_URL), false);
        return deserializer;
    }

    private static Headers headersFor(DomainEvent event) {
        Headers headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_TYPE,
                event.envelope().eventType().getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private static OrderPlaced order() {
        return OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99"))), "EUR");
    }

    private static PaymentAuthorized authorized() {
        return PaymentAuthorized.causedBy(order().envelope(), "order-1", "customer-7",
                new BigDecimal("39.98"), "EUR", "auth-1");
    }

    private static PaymentDeclined declined() {
        return PaymentDeclined.causedBy(order().envelope(), "order-1", "customer-7",
                new BigDecimal("39.98"), "EUR", PaymentDeclined.LIMIT_EXCEEDED);
    }

    @Test
    @DisplayName("deux types sur un meme topic rendent deux classes differentes")
    void twoTypesOnOneTopicYieldTwoClasses() {
        byte[] authorizedBytes;
        byte[] declinedBytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            authorizedBytes = serializer.serialize(PAYMENT_TOPIC, authorized());
            declinedBytes = serializer.serialize(PAYMENT_TOPIC, declined());
        }

        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            DomainEvent first = deserializer.deserialize(
                    PAYMENT_TOPIC, headersFor(authorized()), authorizedBytes);
            DomainEvent second = deserializer.deserialize(
                    PAYMENT_TOPIC, headersFor(declined()), declinedBytes);

            assertThat(first).isInstanceOf(PaymentAuthorized.class);
            assertThat(((PaymentAuthorized) first).authorizationId()).isEqualTo("auth-1");
            assertThat(second).isInstanceOf(PaymentDeclined.class);
            assertThat(((PaymentDeclined) second).reason()).isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
        }
    }

    @Test
    @DisplayName("un header qui contredit l'enveloppe est refuse")
    void aHeaderContradictingTheEnvelopeIsRefused() {
        // DIFFERENTIEL DE PARSEUR. Le delegue valide le payload contre le schema dont l'id est
        // inscrit DANS le message ; le header, lui, voyage hors du payload et n'est couvert par
        // aucune validation. Un message valide comme PaymentAuthorized mais annonce
        // StockReserved serait donc valide sous un contrat et construit sous un autre. Seule
        // l'enveloppe est dans le payload valide : les comparer ferme l'ecart.
        byte[] bytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            bytes = serializer.serialize(PAYMENT_TOPIC, authorized());
        }

        Headers menteur = new RecordHeaders();
        menteur.add(EventHeaders.EVENT_TYPE, "StockReserved".getBytes(StandardCharsets.UTF_8));

        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            assertThatThrownBy(() -> deserializer.deserialize(PAYMENT_TOPIC, menteur, bytes))
                    .isInstanceOf(org.apache.kafka.common.errors.SerializationException.class)
                    .hasMessageContaining("StockReserved")
                    .hasMessageContaining("PaymentAuthorized");
        }
    }

    @Test
    @DisplayName("le payload suffit : sans header eventType, l'enveloppe tranche")
    void thePayloadAloneIsEnough() {
        // WHY cette retombee : le header est une commodite de transport, le payload est le
        // contrat. Un message republie par un outil tiers, ou produit par un autre langage, peut
        // arriver sans nos headers — il reste parfaitement lisible.
        byte[] bytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            bytes = serializer.serialize(PAYMENT_TOPIC, authorized());
        }

        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            assertThat(deserializer.deserialize(PAYMENT_TOPIC, new RecordHeaders(), bytes))
                    .isInstanceOf(PaymentAuthorized.class);
        }
    }

    @Test
    @DisplayName("l'aller-retour ne perd ni l'instant ni l'echelle du montant")
    void theRoundTripLosesNothing() {
        PaymentAuthorized original = authorized();

        byte[] bytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            bytes = serializer.serialize(PAYMENT_TOPIC, original);
        }

        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            PaymentAuthorized reread = (PaymentAuthorized) deserializer.deserialize(
                    PAYMENT_TOPIC, headersFor(original), bytes);

            assertThat(reread.envelope().occurredAt()).isEqualTo(original.envelope().occurredAt());
            assertThat(reread.amount()).isEqualByComparingTo(original.amount());
            // L'echelle, pas seulement la valeur : 120 et 120.00 sont egaux par compareTo et
            // ne se presentent pas de la meme facon a un client (cf. CLAUDE.md §5).
            assertThat(reread.amount().scale()).isEqualTo(original.amount().scale());
            assertThat(reread).isEqualTo(original);
        }
    }

    @Test
    @DisplayName("un type absent du registre leve, au lieu de rendre un objet approximatif")
    void anUnknownTypeThrows() {
        // Un deploiement qui recoit un type qu'il ne connait pas a un vrai probleme : son jar de
        // contrats est en retard. Rendre null, ou un objet partiel, le ferait passer pour normal.
        // L'exception le classe non-retryable, donc DLT : visible, et sans bloquer la partition.
        byte[] bytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            bytes = serializer.serialize(ORDER_TOPIC, order());
        }

        EventTypeRoutingDeserializer deserializer = new EventTypeRoutingDeserializer(
                EventTypeRegistry.of(Map.of()));
        deserializer.configure(Map.of("schema.registry.url", REGISTRY_URL), false);

        try (deserializer) {
            assertThatThrownBy(() -> deserializer.deserialize(
                    ORDER_TOPIC, headersFor(order()), bytes))
                    .isInstanceOf(org.apache.kafka.common.errors.SerializationException.class)
                    .hasMessageContaining("OrderPlaced");
        }
    }

    @Test
    @DisplayName("un tombstone reste nul")
    void nullStaysNull() {
        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            assertThat(deserializer.deserialize(PAYMENT_TOPIC, new RecordHeaders(), (byte[]) null)).isNull();
        }
    }

    @Test
    @DisplayName("un message hors contrat est refuse a la lecture")
    void aMessageOutsideTheContractIsRefused() {
        // La validation a la lecture n'est pas une redondance du producteur : rien n'empeche un
        // autre producteur, mal configure, d'ecrire dans le topic (le broker ne lit pas les
        // messages, le registre ne voit que les schemas).
        byte[] bytes;
        try (EventJsonSchemaSerializer serializer = serializer()) {
            bytes = serializer.serialize(PAYMENT_TOPIC, authorized());
        }
        // On abime le montant pour le faire sortir du schema (exclusiveMinimum: 0).
        String payload = new String(bytes, 5, bytes.length - 5, StandardCharsets.UTF_8)
                .replace("\"amount\":39.98", "\"amount\":-1");
        byte[] corrupted = new byte[5 + payload.getBytes(StandardCharsets.UTF_8).length];
        System.arraycopy(bytes, 0, corrupted, 0, 5);
        System.arraycopy(payload.getBytes(StandardCharsets.UTF_8), 0,
                corrupted, 5, payload.getBytes(StandardCharsets.UTF_8).length);

        try (EventTypeRoutingDeserializer deserializer = deserializer()) {
            assertThatThrownBy(() -> deserializer.deserialize(
                    PAYMENT_TOPIC, headersFor(authorized()), corrupted))
                    .isInstanceOf(org.apache.kafka.common.errors.SerializationException.class);
        }
    }
}
