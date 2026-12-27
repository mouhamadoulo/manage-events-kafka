package com.formation.eda.analytics.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("rafale de commandes d'un client")
class CustomerBurstTest {

    private static final Instant T0 = Instant.parse("2026-12-19T12:16:05Z");

    @Test
    @DisplayName("l'agregat vide ne connait pas encore son client")
    void theEmptyAggregateHasNoCustomer() {
        // L'Initializer de Kafka Streams est un () -> V : il ne recoit jamais la cle.
        assertThat(CustomerBurst.empty().customerId()).isNull();
        assertThat(CustomerBurst.empty().count()).isZero();
        assertThat(CustomerBurst.empty().forCustomer("cust-1").customerId()).isEqualTo("cust-1");
    }

    @Test
    @DisplayName("refuse de changer de client en cours de route")
    void theAggregateRefusesAnotherCustomer() {
        assertThatThrownBy(() -> CustomerBurst.empty("cust-1").forCustomer("cust-2"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cust-1");
    }

    @Test
    @DisplayName("compte les commandes et borne la fenetre par les instants d'evenement")
    void theWindowBoundsFollowTheEventInstants() {
        CustomerBurst burst = CustomerBurst.empty("cust-lat2")
                .with("order-a", T0.plusSeconds(10))
                .with("order-b", T0)
                .with("order-c", T0.plusSeconds(40));

        assertThat(burst.count()).isEqualTo(3);
        assertThat(burst.orderIds()).containsExactly("order-a", "order-b", "order-c");
        // Les bornes suivent les horodatages, pas l'ordre d'arrivee : order-b est arrive en
        // second mais il est le plus ancien.
        assertThat(burst.firstAt()).isEqualTo(T0);
        assertThat(burst.lastAt()).isEqualTo(T0.plusSeconds(40));
    }

    @Test
    @DisplayName("ne compte pas deux fois la meme commande")
    void theSameOrderIsCountedOnce() {
        // WHY: un rejeu ou un reequilibrage fait revoir un record. Compter deux fois ferait
        // franchir le seuil a un client qui n'a rien fait de plus, et l'alerte citerait deux
        // fois le meme identifiant, donc serait indefendable.
        CustomerBurst burst = CustomerBurst.empty("cust-1")
                .with("order-a", T0)
                .with("order-a", T0.plusSeconds(5));

        assertThat(burst.count()).isEqualTo(1);
        assertThat(burst.lastAt()).as("le doublon ne doit pas etendre la fenetre").isEqualTo(T0);
    }

    @Test
    @DisplayName("l'agregat est immuable")
    void theAggregateIsImmutable() {
        CustomerBurst one = CustomerBurst.empty("cust-1").with("order-a", T0);
        CustomerBurst two = one.with("order-b", T0.plusSeconds(1));

        assertThat(one.count()).isEqualTo(1);
        assertThat(two.count()).isEqualTo(2);
        assertThatThrownBy(() -> one.orderIds().add("order-x"))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
