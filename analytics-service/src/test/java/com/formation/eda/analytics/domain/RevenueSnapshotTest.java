package com.formation.eda.analytics.domain;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** L'arithmetique de l'agregat. Pour de la monnaie, l'echelle fait partie du resultat. */
class RevenueSnapshotTest {

    @Test
    void anemptySnapshotCountsNothing() {
        RevenueSnapshot empty = RevenueSnapshot.empty("EUR");

        assertThat(empty.orders()).isZero();
        assertThat(empty.total()).isEqualByComparingTo("0");
        assertThat(empty.averageBasket()).isEqualByComparingTo("0");
    }

    /**
     * L'echelle du total vient des montants, pas d'une convention.
     *
     * <p>{@code isEqualByComparingTo} ne suffirait pas : il tient 1.2E+2 pour egal a 120.00. Ici
     * c'est la REPRESENTATION qui est verifiee, parce que c'est elle qui se perd en silence
     * (CLAUDE.md §5).
     */
    @Test
    void thescaleOfTheAmountsSurvivesTheSum() {
        RevenueSnapshot sum = RevenueSnapshot.empty("EUR")
                .plus(new BigDecimal("120.00"))
                .plus(new BigDecimal("9.90"));

        assertThat(sum.orders()).isEqualTo(2);
        assertThat(sum.total().toPlainString()).isEqualTo("129.90");
    }

    @Test
    void twosnapshotsOfTheSameCurrencyCombine() {
        RevenueSnapshot a = RevenueSnapshot.of("EUR", new BigDecimal("120.00"));
        RevenueSnapshot b = RevenueSnapshot.of("EUR", new BigDecimal("30.50"));

        RevenueSnapshot sum = a.plus(b);

        assertThat(sum.orders()).isEqualTo(2);
        assertThat(sum.total().toPlainString()).isEqualTo("150.50");
        assertThat(sum.currency()).isEqualTo("EUR");
    }

    /**
     * Deux devises ne s'additionnent pas.
     *
     * <p>Le cas ne peut survenir que si le groupement par devise est casse. Sommer rendrait un
     * total sans unite, portant la devise du premier operande — faux, et parfaitement credible.
     */
    @Test
    void twocurrenciesRefuseToCombine() {
        RevenueSnapshot euros = RevenueSnapshot.of("EUR", new BigDecimal("120.00"));
        RevenueSnapshot dollars = RevenueSnapshot.of("USD", new BigDecimal("80.00"));

        assertThatThrownBy(() -> euros.plus(dollars))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("EUR")
                .hasMessageContaining("USD");
    }

    @Test
    void theaverageBasketIsRoundedToTheCent() {
        RevenueSnapshot sum = RevenueSnapshot.empty("EUR")
                .plus(new BigDecimal("10.00"))
                .plus(new BigDecimal("10.00"))
                .plus(new BigDecimal("10.01"));

        // 30.01 / 3 = 10.003333... -> 10.00 au centime
        assertThat(sum.averageBasket().toPlainString()).isEqualTo("10.00");
    }

    /** Division par zero : un panier moyen sans commande vaut zero, il ne leve pas. */
    @Test
    void theaverageBasketOfNoOrderIsZero() {
        assertThat(RevenueSnapshot.empty("EUR").averageBasket()).isEqualByComparingTo("0");
    }
}
