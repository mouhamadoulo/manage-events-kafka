package com.formation.eda.events.order;

import com.formation.eda.events.EventEnvelope;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderPlacedTest {

    private static final List<OrderLine> TWO_LINES = List.of(
            new OrderLine("SKU-1", 2, new BigDecimal("19.99")),
            new OrderLine("SKU-2", 1, new BigDecimal("5.00")));

    @Test
    @DisplayName("la fabrique calcule le total et genere une enveloppe racine")
    void factoryComputesTotalAndBuildsRootEnvelope() {
        OrderPlaced event = OrderPlaced.of("order-1", "customer-7", TWO_LINES, "EUR");

        assertThat(event.totalAmount()).isEqualByComparingTo("44.98");
        assertThat(event.envelope().eventType()).isEqualTo("OrderPlaced");
        assertThat(event.envelope().aggregateId()).isEqualTo("order-1");
        // 2 depuis P8-T8 : la fabrique produit toujours la version COURANTE du contrat. Un
        // evenement neuf en version 1 serait un evenement que l'upcasting devrait rattraper des sa
        // naissance.
        assertThat(event.envelope().version()).isEqualTo(OrderPlaced.VERSION).isEqualTo(2);
        assertThat(event.envelope().isRoot()).isTrue();
    }

    @Test
    @DisplayName("la cle de partition est l'orderId : l'ordre est garanti par commande")
    void partitionKeyIsTheOrderId() {
        OrderPlaced event = OrderPlaced.of("order-42", "customer-7", TWO_LINES, "EUR");

        assertThat(event.partitionKey()).isEqualTo("order-42");
    }

    @Test
    @DisplayName("les lignes sont recopiees : modifier la liste d'origine ne change pas l'evenement")
    void linesAreDefensivelyCopied() {
        List<OrderLine> mutable = new ArrayList<>(TWO_LINES);
        OrderPlaced event = OrderPlaced.of("order-1", "customer-7", mutable, "EUR");

        mutable.clear();

        assertThat(event.lines()).hasSize(2);
        assertThatThrownBy(() -> event.lines().add(new OrderLine("SKU-3", 1, BigDecimal.ONE)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    @DisplayName("un evenement invalide ne peut pas exister")
    void invalidEventsAreRejected() {
        EventEnvelope envelope = EventEnvelope.root(OrderPlaced.TYPE, "order-1", 1);

        assertThatThrownBy(() -> new OrderPlaced(envelope, "order-1", "c-1", List.of(), BigDecimal.TEN, "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sans ligne");

        assertThatThrownBy(() -> new OrderPlaced(envelope, "order-1", "c-1", TWO_LINES, BigDecimal.ZERO, "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("totalAmount");

        assertThatThrownBy(() -> new OrderLine("SKU-1", 0, BigDecimal.ONE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quantity");
    }

    @Test
    @DisplayName("channel NULL est accepte par le record, et c'est delibere")
    void anullChannelIsAcceptedByTheRecord() {
        // Seul composant de ce record a ne pas etre exige, et la raison n'est pas de la mollesse :
        // les topics portent des OrderPlaced v1 pour toute la duree de retention, et les quatre
        // consumers de la saga les relisent avec CETTE classe. Exiger le champ casserait quatre
        // services sans qu'une ligne de leur code ne change.
        //
        // Ici, null se lit « payload v1, canal pas encore upcaste » — jamais « pas de canal ».
        // La rigueur vit dans le domaine : Order.create refuse null, et c'est l'upcasting qui
        // garantit qu'une histoire v1 y arrive en UNKNOWN.
        EventEnvelope v1 = EventEnvelope.root(OrderPlaced.TYPE, "order-1", 1);

        OrderPlaced relu = new OrderPlaced(v1, "order-1", "c-1", TWO_LINES,
                BigDecimal.TEN, "EUR", null);

        assertThat(relu.channel()).isNull();
        assertThat(relu.envelope().version()).isEqualTo(1);
    }

    @Test
    @DisplayName("la fabrique sans canal rend UNKNOWN, en version 2")
    void thefactoryWithoutAChannelYieldsUnknown() {
        // UNKNOWN y est un constat exact — le laboratoire et la demonstration n'ont vraiment pas
        // l'information — et non une commodite : le chemin de production passe le canal recu.
        OrderPlaced sansCanal = OrderPlaced.of("order-1", "c-1", TWO_LINES, "EUR");

        assertThat(sansCanal.channel()).isEqualTo(OrderChannel.UNKNOWN);
        assertThat(sansCanal.envelope().version()).isEqualTo(2);
    }
}
