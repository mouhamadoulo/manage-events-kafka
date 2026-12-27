package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.RevenueSnapshot;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/** Le serde du changelog. Ce qui se verifie ici est l'ECRITURE, pas seulement l'aller-retour. */
class RevenueSnapshotSerdeTest {

    private static final String TOPIC = "revenue-changelog";

    @Test
    void itmakesTheRoundTrip() {
        try (RevenueSnapshotSerde serde = new RevenueSnapshotSerde()) {
            RevenueSnapshot before = new RevenueSnapshot("EUR", 3L, new BigDecimal("150.50"));

            byte[] bytes = serde.serializer().serialize(TOPIC, before);
            RevenueSnapshot after = serde.deserializer().deserialize(TOPIC, bytes);

            assertThat(after).isEqualTo(before);
            assertThat(after.total().toPlainString()).isEqualTo("150.50");
        }
    }

    /**
     * Le montant part en notation PLEINE, jamais en scientifique.
     *
     * <p>C'est le piege deja paye cote producteur, par un autre chemin : un total de 120,00 ecrit
     * {@code 1.2E+2} reste un JSON valide et se relit sans erreur, mais devient illisible pour qui
     * inspecte le changelog a la main — et c'est comme cela que la perte precedente avait fini par
     * se voir. Le test lit donc les OCTETS.
     */
    @Test
    void themonetaryScaleIsWrittenPlainly() {
        try (RevenueSnapshotSerde serde = new RevenueSnapshotSerde()) {
            RevenueSnapshot snapshot = new RevenueSnapshot("EUR", 1L, new BigDecimal("120.00"));

            String json = new String(
                    serde.serializer().serialize(TOPIC, snapshot), StandardCharsets.UTF_8);

            assertThat(json).contains("120.00");
            assertThat(json).doesNotContain("E+");
            assertThat(json).doesNotContain("1.2E");
        }
    }

    /**
     * Le panier moyen n'est PAS ecrit.
     *
     * <p>{@code averageBasket()} est nomme sans prefixe {@code get}/{@code is} exactement pour
     * cela : un accesseur derive devient une propriete Jackson et part dans le JSON (CLAUDE.md
     * §5). Un champ stocke qui peut diverger de ce dont il derive est un bug en attente, et la
     * prochaine refactorisation qui le renommerait {@code getAverageBasket()} doit casser ici.
     */
    @Test
    void thederivedFieldDoesNotLeakIntoTheJson() {
        try (RevenueSnapshotSerde serde = new RevenueSnapshotSerde()) {
            String json = new String(
                    serde.serializer().serialize(
                            TOPIC, new RevenueSnapshot("EUR", 2L, new BigDecimal("20.00"))),
                    StandardCharsets.UTF_8);

            assertThat(json).doesNotContain("average");
            assertThat(json).contains("currency").contains("orders").contains("total");
        }
    }

    /** Un null reste un null dans les deux sens : un tombstone doit traverser le serde. */
    @Test
    void nullstaysNull() {
        try (RevenueSnapshotSerde serde = new RevenueSnapshotSerde()) {
            assertThat(serde.serializer().serialize(TOPIC, null)).isNull();
            assertThat(serde.deserializer().deserialize(TOPIC, null)).isNull();
        }
    }
}
