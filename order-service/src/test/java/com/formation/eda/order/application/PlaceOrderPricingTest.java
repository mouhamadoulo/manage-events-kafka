package com.formation.eda.order.application;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.RequestedLine;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le prix vient du catalogue, et d'aucun autre endroit (P12-T8).
 *
 * <p>Ce que ces tests eprouvent n'est pas « le calcul du total » mais la <b>provenance</b> du
 * prix. Avant cette tache, {@code PlaceOrderRequest.Line} portait un {@code unitPrice} borne par
 * {@code @DecimalMax("1000000.00")} : un prix de 0,01 EUR sur un article a 600 EUR etait donc
 * parfaitement valide au regard de la validation, de la base, du schema JSON et de tout consumer
 * en aval. La trace en base le montre — {@code SKU-1} commande entre <b>9,00</b> et
 * <b>600,00</b>, le meme article.
 */
@ExtendWith(InTransaction.class)
class PlaceOrderPricingTest {

    private final PlaceOrderServiceTest.CapturingOutbox outbox =
            new PlaceOrderServiceTest.CapturingOutbox();
    private final PlaceOrderServiceTest.CapturingOrders orders =
            new PlaceOrderServiceTest.CapturingOrders();
    private final InMemoryOrderHistory history = new InMemoryOrderHistory();
    private final InMemoryProductCatalog catalogue = new InMemoryProductCatalog()
            .withProduct("SKU-1", "10.00", "EUR")
            .withProduct("SKU-4", "80.00", "EUR")
            .withProduct("SKU-USD", "12.00", "USD");

    private PlaceOrderService service() {
        return new PlaceOrderService(
                orders,
                new OutboxWriter(outbox, JsonMapper.builder().build(),
                        TracePropagation.disabled()),
                history.appender(),
                catalogue);
    }

    @Test
    @DisplayName("le prix de la ligne est celui du catalogue")
    void theLinePriceComesFromTheCatalogue() {
        var placed = service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-4", 2)),
                "EUR",
                OrderChannel.WEB);

        // 2 x 80,00 : le client n'a fourni que le SKU et la quantite.
        assertThat(orders.saved.get(0).getTotalAmount()).isEqualByComparingTo("160.00");
        assertThat(orders.saved.get(0).getLines()).singleElement()
                .satisfies(line -> assertThat(line.getUnitPrice())
                        .isEqualByComparingTo(new BigDecimal("80.00")));
        assertThat(placed.orderId()).startsWith("order-");
    }

    @Test
    @DisplayName("un article inconnu est refuse, et n'est pas facture zero")
    void anUnknownProductIsRefused() {
        assertThatThrownBy(() -> service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-INVENTE", 1)),
                "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SKU-INVENTE");

        // Rien n'a ete ecrit : le refus arrive AVANT la commande, pas apres.
        assertThat(orders.saved).isEmpty();
        assertThat(outbox.inserted).isEmpty();
    }

    @Test
    @DisplayName("un article retire de la vente est refuse comme un inconnu")
    void aRetiredProductIsRefusedToo() {
        catalogue.withRetiredProduct("SKU-4");

        assertThatThrownBy(() -> service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-4", 1)),
                "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("une devise qui ne correspond pas au catalogue est refusee")
    void aCurrencyThatDoesNotMatchTheCatalogueIsRefused() {
        // WHY ce test : sans lui, commander un article tarife 12,00 USD en demandant « EUR »
        // passerait, et la commande porterait 12,00 EUR. Le prix serait celui du catalogue et le
        // montant serait quand meme faux — le chiffre est juste, l'unite ne l'est pas.
        assertThatThrownBy(() -> service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-USD", 1)),
                "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("USD");

        assertThat(orders.saved).isEmpty();
    }

    @Test
    @DisplayName("une commande melangeant deux devises est refusee en entier")
    void anOrderMixingTwoCurrenciesIsRefusedWhole() {
        assertThatThrownBy(() -> service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-1", 1), new RequestedLine("SKU-USD", 1)),
                "EUR",
                OrderChannel.WEB))
                .isInstanceOf(IllegalArgumentException.class);

        // Le refus est total : pas de commande partielle avec la seule ligne valide.
        assertThat(orders.saved).isEmpty();
        assertThat(outbox.inserted).isEmpty();
    }

    @Test
    @DisplayName("l'evenement publie porte le prix du catalogue")
    void thePublishedEventCarriesTheCataloguePrice() {
        service().placeOrder(
                "customer-7",
                List.of(new RequestedLine("SKU-1", 3)),
                "EUR",
                OrderChannel.WEB);

        // Le prix ne doit pas seulement etre juste en base : c'est l'evenement que les cinq
        // services de la saga lisent, paiement compris.
        assertThat(outbox.inserted).singleElement()
                .satisfies(row -> assertThat(row.payload()).contains("\"unitPrice\":10.00"));
    }
}
