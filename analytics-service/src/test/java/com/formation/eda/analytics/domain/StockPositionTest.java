package com.formation.eda.analytics.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("position de stock agregee par SKU")
class StockPositionTest {

    private static final Instant T0 = Instant.parse("2026-12-27T10:00:00Z");
    private static final Instant T1 = Instant.parse("2026-12-27T10:05:00Z");

    @Test
    @DisplayName("part a zero, sans disponibilite connue")
    void theInitialPositionKnowsNothing() {
        StockPosition empty = StockPosition.empty("SKU-1");

        assertThat(empty.sku()).isEqualTo("SKU-1");
        assertThat(empty.reservedNet()).isZero();
        assertThat(empty.reservations()).isZero();
        assertThat(empty.releases()).isZero();
        assertThat(empty.refusals()).isZero();
        assertThat(empty.lastEventAt()).isNull();

        // WHY: null et non 0. Le topic ne porte aucune ligne de base, donc « on ne sait pas »
        // est l'etat de depart honnete ; 0 affirmerait une rupture de stock.
        assertThat(empty.lastKnownAvailable())
                .as("aucun evenement vu : la disponibilite est INCONNUE, pas nulle")
                .isNull();
    }

    @Test
    @DisplayName("une reservation augmente le net, une liberation le diminue")
    void theDeltasAccumulate() {
        StockPosition p = StockPosition.empty("SKU-1")
                .reserved(3, T0)
                .reserved(2, T0)
                .released(4, T1);

        assertThat(p.reservedNet()).isEqualTo(1);
        assertThat(p.reservations()).isEqualTo(2);
        assertThat(p.releases()).isEqualTo(1);
        assertThat(p.lastEventAt()).isEqualTo(T1);
    }

    /**
     * Le test le plus important de cette classe.
     *
     * <p>{@code shop.inventory.events.v1} est en {@code cleanup.policy=delete} avec 7 jours de
     * retention. Une liberation dont la reservation est tombee hors de la retention arrive donc
     * seule, et le net passe sous zero. Ce n'est pas une anomalie a corriger : c'est la
     * consequence exacte d'agreger un flux de DELTAS sur un topic a retention finie, et le
     * resultat depend de l'instant ou l'on a commence a lire.
     *
     * <p><b>Ne pas borner a zero.</b> Un {@code Math.max(0, ...)} rendrait le chiffre credible en
     * toute circonstance et effacerait le seul signal qui dit « cette agregation a commence au
     * milieu de l'histoire ». Un nombre negatif est un aveu lisible ; un zero est un mensonge
     * plausible.
     */
    @Test
    @DisplayName("le net PEUT etre negatif, et ce n'est pas borne")
    void theNetGoesNegativeWhenHistoryIsTruncated() {
        StockPosition p = StockPosition.empty("SKU-1").released(5, T0);

        assertThat(p.reservedNet())
                .as("une liberation orpheline doit se voir, pas etre lissee a zero")
                .isEqualTo(-5);
    }

    @Test
    @DisplayName("un refus enregistre la disponibilite observee sans toucher au net")
    void theRefusalRecordsAnAbsoluteReading() {
        StockPosition p = StockPosition.empty("SKU-1").reserved(2, T0).refused(10, 7, T1);

        // WHY: StockUnavailable est le SEUL des trois evenements a porter une valeur absolue
        // (available). C'est une observation datee, pas l'etat courant : elle vieillit des
        // l'evenement suivant. D'ou le nom lastKnownAvailable, et non available.
        assertThat(p.lastKnownAvailable()).isEqualTo(7);
        assertThat(p.refusals()).isEqualTo(1);
        assertThat(p.reservedNet())
                .as("un refus ne reserve rien : le net ne bouge pas")
                .isEqualTo(2);
    }

    @Test
    @DisplayName("l'horodatage ne recule pas")
    void theLastEventAtNeverGoesBackwards() {
        // WHY: les records d'une meme partition arrivent dans l'ordre, mais un rejeu ou une
        // reaffectation peut en rejouer d'anciens. Un horodatage qui recule ferait croire que la
        // position a « rajeuni ».
        StockPosition p = StockPosition.empty("SKU-1").reserved(1, T1).reserved(1, T0);

        assertThat(p.lastEventAt()).isEqualTo(T1);
    }

    /**
     * {@code forSku} existe parce que l'{@link org.apache.kafka.streams.kstream.Initializer} de
     * Kafka Streams <b>ne recoit pas la cle</b> : sa signature est {@code () -> V}. La valeur
     * initiale ne peut donc pas connaitre son SKU, et c'est l'agregateur — lui, appele avec la
     * cle — qui le fixe au premier evenement. La methode sert les deux usages : elle lie un SKU
     * encore inconnu, et elle refuse d'en changer ensuite.
     */
    @Test
    @DisplayName("lie le SKU au premier evenement, puis refuse d'en changer")
    void theSkuIsBoundOnceThenFixed() {
        assertThat(StockPosition.empty().sku()).isNull();
        assertThat(StockPosition.empty().forSku("SKU-1").sku()).isEqualTo("SKU-1");
        assertThat(StockPosition.empty("SKU-1").forSku("SKU-1").sku()).isEqualTo("SKU-1");

        assertThatThrownBy(() -> StockPosition.empty("SKU-1").forSku("SKU-2"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SKU-1")
                .hasMessageContaining("SKU-2");
    }

    @Test
    @DisplayName("une quantite negative est refusee a l'entree")
    void theQuantityMustBePositive() {
        // WHY: les trois evenements declarent des quantites positives. Une valeur negative
        // signifierait qu'un producteur a invente une convention de signe, et l'accepter
        // silencieusement melangerait les deux conventions dans le meme compteur.
        assertThatThrownBy(() -> StockPosition.empty("SKU-1").reserved(-1, T0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StockPosition.empty("SKU-1").released(0, T0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
