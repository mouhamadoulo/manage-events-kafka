package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.StockPosition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("serde de la position de stock")
class StockPositionSerdeTest {

    private static final String TOPIC = "analytics-service-stock-by-sku-changelog";
    private static final Instant AT = Instant.parse("2026-12-27T10:05:00Z");

    private final StockPositionSerde serde = new StockPositionSerde();

    private String json(StockPosition p) {
        return new String(serde.serializer().serialize(TOPIC, p), StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("fait l'aller-retour sans rien perdre")
    void theRoundTripPreservesEverything() {
        StockPosition p = StockPosition.empty("SKU-1").reserved(3, AT).refused(10, 7, AT);

        StockPosition back = serde.deserializer()
                .deserialize(TOPIC, serde.serializer().serialize(TOPIC, p));

        assertThat(back).isEqualTo(p);
    }

    /**
     * Le piege de CLAUDE.md §5 vu par l'autre bout.
     *
     * <p>Cote evenements, Jackson 2 sans module {@code java.time} ecrit un {@code Instant} en
     * timestamp decimal ({@code 1795344536.104638100}) la ou Jackson 3 ecrit de l'ISO-8601 : un
     * meme champ change de <b>type</b> selon le mapper. Ce serde est en Jackson 3 et ne traverse
     * aucun contrat, mais le changelog se relit a la main en diagnostic — un nombre a virgule y
     * serait illisible, et surtout il signalerait que le mapper a change sous nos pieds.
     */
    @Test
    @DisplayName("ecrit l'horodatage en ISO-8601, pas en timestamp decimal")
    void theInstantIsWrittenAsIso() {
        String body = json(StockPosition.empty("SKU-1").reserved(1, AT));

        assertThat(body).contains("2026-12-27T10:05:00Z");
        assertThat(body)
                .as("un timestamp decimal signalerait un mapper sans support java.time")
                .doesNotContain("1798");
    }

    @Test
    @DisplayName("un net negatif survit a l'aller-retour")
    void theNegativeNetSurvives() {
        // WHY: c'est la valeur qui dit « l'agregation a commence au milieu de l'histoire ». Un
        // serde qui la perdrait, ou la bornerait, effacerait ce signal.
        StockPosition p = StockPosition.empty("SKU-1").released(5, AT);

        assertThat(serde.deserializer()
                .deserialize(TOPIC, serde.serializer().serialize(TOPIC, p))
                .reservedNet()).isEqualTo(-5);
    }

    @Test
    @DisplayName("une disponibilite inconnue reste nulle, et ne devient pas zero")
    void theUnknownAvailabilityStaysNull() {
        StockPosition p = StockPosition.empty("SKU-1").reserved(1, AT);

        assertThat(p.lastKnownAvailable()).isNull();
        assertThat(serde.deserializer()
                .deserialize(TOPIC, serde.serializer().serialize(TOPIC, p))
                .lastKnownAvailable())
                .as("0 affirmerait une rupture de stock jamais observee")
                .isNull();
    }

    @Test
    @DisplayName("n'ecrit que les champs du record")
    void theJsonCarriesNoPhantomField() {
        // WHY: une methode prefixee is/get sur un record devient une propriete Jackson
        // (CLAUDE.md §5, le cas isRoot()). Asserter la liste EXACTE est le seul controle qui
        // attrape l'ajout d'un accesseur derive.
        assertThat(json(StockPosition.empty("SKU-1").reserved(1, AT)))
                .isEqualTo("{\"sku\":\"SKU-1\",\"reservedNet\":1,\"reservations\":1,"
                        + "\"releases\":0,\"refusals\":0,\"lastKnownAvailable\":null,"
                        + "\"lastEventAt\":\"2026-12-27T10:05:00Z\"}");
    }

    @Test
    @DisplayName("null reste null dans les deux sens")
    void nullStaysNull() {
        assertThat(serde.serializer().serialize(TOPIC, null)).isNull();
        assertThat(serde.deserializer().deserialize(TOPIC, null)).isNull();
    }
}
