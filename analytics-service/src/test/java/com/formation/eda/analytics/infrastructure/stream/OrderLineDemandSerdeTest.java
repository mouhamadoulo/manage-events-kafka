package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.OrderLineDemand;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("serde des lignes de commande re-clees")
class OrderLineDemandSerdeTest {

    private static final String TOPIC = "analytics-service-stock-order-lines-by-sku-repartition";
    private static final Instant AT = Instant.parse("2026-12-27T10:05:00Z");

    private final OrderLineDemandSerde serde = new OrderLineDemandSerde();

    @Test
    @DisplayName("fait l'aller-retour sans rien perdre")
    void theRoundTripPreservesEverything() {
        OrderLineDemand demand = new OrderLineDemand("order-1", "SKU-1", 3, AT);

        assertThat(serde.deserializer()
                .deserialize(TOPIC, serde.serializer().serialize(TOPIC, demand)))
                .isEqualTo(demand);
    }

    @Test
    @DisplayName("n'ecrit que les champs du record")
    void theJsonCarriesNoPhantomField() {
        // WHY: OrderLine du contrat porte un lineTotal() derive, nomme SANS prefixe get/is
        // precisement pour ne pas fuir dans le JSON (CLAUDE.md §5). Le meme controle vaut ici :
        // asserter la liste EXACTE est le seul qui attrape l'ajout d'un accesseur derive.
        String body = new String(
                serde.serializer().serialize(TOPIC, new OrderLineDemand("order-1", "SKU-1", 3, AT)),
                StandardCharsets.UTF_8);

        assertThat(body).isEqualTo("{\"orderId\":\"order-1\",\"sku\":\"SKU-1\","
                + "\"quantity\":3,\"occurredAt\":\"2026-12-27T10:05:00Z\"}");
    }

    @Test
    @DisplayName("null reste null dans les deux sens")
    void nullStaysNull() {
        assertThat(serde.serializer().serialize(TOPIC, null)).isNull();
        assertThat(serde.deserializer().deserialize(TOPIC, null)).isNull();
    }
}
