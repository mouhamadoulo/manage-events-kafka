package com.formation.eda.e2e;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * La saga choregraphiee de bout en bout : les deux chemins (P10-T5).
 *
 * <p><b>Ce que ce test etablit, et qu'aucun autre ne pouvait etablir.</b> Chaque service avait ses
 * tests, y compris d'integration ; la saga <b>entiere</b>, elle, n'avait jamais ete exercee
 * autrement qu'a la main, en lancant les services et en lisant les topics (phases 6 a 9). Ce qui ne
 * se verifie qu'ici tient en une phrase : <b>personne n'orchestre</b>. Aucun des quatre services ne
 * connait les autres, aucun ne sait qu'une saga existe, et pourtant une commande traverse les
 * quatre et revient a un etat terminal — ou revient en arriere.
 *
 * <p>Le scenario entre par <b>HTTP</b>, comme un vrai client, et se verifie dans les <b>quatre
 * bases</b>, jamais en lisant les topics : ce qui compte pour un client n'est pas qu'un evenement
 * soit passe, mais que chaque service ait change d'etat.
 *
 * <p><b>Les deux chemins.</b>
 * <ul>
 *   <li><i>Nominal</i> : {@code POST /orders} → paiement autorise → stock reserve → expedition
 *       creee → commande {@code COMPLETED}. Quatre services, trois topics, zero appel direct.</li>
 *   <li><i>Compensation</i> : meme entree, article en rupture. Le paiement est autorise
 *       <b>d'abord</b>, puis le stock manque : la saga doit alors <b>defaire</b> ce qui etait deja
 *       commite ailleurs — c'est la seule facon d'annuler quand il n'y a pas de transaction
 *       distribuee. La commande passe {@code CANCELLED} et le paiement est <b>rembourse</b>.</li>
 * </ul>
 */
@DisplayName("la saga de bout en bout")
class SagaEndToEndIT {

    /** Large : il couvre quatre services, une outbox par service et deux topics de bout en bout. */
    private static final Duration SAGA_TIMEOUT = Duration.ofSeconds(60);

    private static final String EMPTY_SKU = "SKU-E2E-VIDE";

    private static JdbcClient orders;
    private static JdbcClient payments;
    private static JdbcClient inventory;
    private static JdbcClient shipping;
    private static RestClient http;

    @BeforeAll
    static void bootTheSaga() {
        SagaStack.start();

        orders = SagaStack.jdbc(SagaStack.ORDER_DATABASE);
        payments = SagaStack.jdbc(SagaStack.PAYMENT_DATABASE);
        inventory = SagaStack.jdbc(SagaStack.INVENTORY_DATABASE);
        shipping = SagaStack.jdbc(SagaStack.SHIPPING_DATABASE);
        http = RestClient.create(SagaStack.orderServiceUrl());

        // Un article en rupture, pour le chemin de compensation. Zero et non « absent » : une
        // rupture est un etat connu du stock, pas une ignorance.
        inventory.sql("""
                insert into stock (sku, available) values (?, 0)
                on conflict (sku) do update set available = 0
                """).param(EMPTY_SKU).update();
    }

    @AfterAll
    static void stopTheSaga() {
        SagaStack.stop();
    }

    @Test
    @DisplayName("chemin nominal : la commande traverse les quatre services et finit COMPLETED")
    void thehappyPathCompletesAcrossTheFourServices() {
        int availableBefore = availableOf("SKU-1");

        String orderId = placeOrder("cust-e2e-ok", "SKU-1", 2, "10.00");

        await().atMost(SAGA_TIMEOUT).untilAsserted(() ->
                assertThat(statusOf(orderId)).contains("COMPLETED"));

        // Chaque service a change d'etat DANS SA BASE, et c'est cela le resultat de la saga.
        assertThat(paymentStatusOf(orderId))
                .as("payment-service a autorise le paiement")
                .contains("AUTHORIZED");
        assertThat(reservationStatusOf(orderId))
                .as("inventory-service a reserve le stock")
                .contains("RESERVED");
        assertThat(trackingNumberOf(orderId))
                .as("shipping-service a cree l'expedition")
                .isPresent();

        // Et le stock a reellement bouge : deux unites passees de disponibles a reservees.
        assertThat(availableOf("SKU-1"))
                .as("deux unites retirees du disponible")
                .isEqualTo(availableBefore - 2);

        // Aucun evenement n'a ete abandonne en chemin : une DLT non vide voudrait dire que la
        // saga a abouti MALGRE un echec, ce qui n'est pas la meme chose qu'aboutir.
        assertThat(deadLetterCount()).as("aucune ligne d'outbox en quarantaine").isZero();
    }

    @Test
    @DisplayName("compensation : le stock manque, donc le paiement deja autorise est rembourse")
    void thecompensationRefundsAPaymentThatWasAlreadyAuthorized() {
        // WHY un identifiant client qui ne finit ni par « -ko » ni par « -nsf » : ce sont les
        // marqueurs de refus d'AuthorizationPolicy. Un « cust-e2e-ko » a d'abord ete ecrit ici, et
        // le test a bien vu une compensation — mais celle du paiement REFUSE, pas celle de la
        // rupture de stock. Deux chemins de compensation differents, un seul symptome : la
        // commande annulee. Le test passait a cote de ce qu'il croyait eprouver.
        String orderId = placeOrder("cust-e2e-stock", EMPTY_SKU, 1, "15.00");

        await().atMost(SAGA_TIMEOUT).untilAsserted(() ->
                assertThat(statusOf(orderId)).contains("CANCELLED"));

        assertThat(reservationStatusOf(orderId))
                .as("inventory-service a constate la rupture")
                .contains("UNAVAILABLE");

        // LE point de la tache. Le paiement avait ete autorise — donc commite, chez un autre
        // service, dans une autre base. Rien ne peut l'annuler par un rollback : il faut une
        // operation INVERSE, declenchee par l'evenement d'annulation. C'est tout le pattern.
        await().atMost(SAGA_TIMEOUT).untilAsserted(() ->
                assertThat(refundIdOf(orderId))
                        .as("payment-service a rembourse apres l'annulation")
                        .isPresent());
        assertThat(paymentStatusOf(orderId))
                .as("le paiement reste trace comme ayant ete autorise, puis rembourse")
                .contains("AUTHORIZED");

        // Et aucune expedition n'a ete creee : la compensation ne doit pas laisser passer l'etape
        // suivante.
        assertThat(trackingNumberOf(orderId))
                .as("shipping-service ne cree rien pour une commande annulee")
                .isEmpty();

        assertThat(availableOf(EMPTY_SKU))
                .as("le stock reste a zero : rien n'a ete reserve, donc rien a liberer")
                .isZero();
    }

    // ---------------------------------------------------------------- outils

    private String placeOrder(String customerId, String sku, int quantity, String unitPrice) {
        Map<?, ?> response = http.post()
                .uri("/orders")
                .header("Content-Type", "application/json")
                .body(Map.of(
                        "customerId", customerId,
                        "currency", "EUR",
                        "channel", "WEB",
                        "lines", List.of(Map.of(
                                "sku", sku,
                                "quantity", quantity,
                                "unitPrice", unitPrice))))
                .retrieve()
                .body(Map.class);

        assertThat(response).as("reponse de POST /orders").isNotNull();
        String orderId = String.valueOf(response.get("orderId"));
        assertThat(orderId).as("l'identifiant rendu par POST /orders").isNotBlank();
        return orderId;
    }

    private Optional<String> statusOf(String orderId) {
        return orders.sql("select status from orders where order_id = ?")
                .param(orderId).query(String.class).optional();
    }

    private Optional<String> paymentStatusOf(String orderId) {
        return payments.sql("select status from payment where order_id = ?")
                .param(orderId).query(String.class).optional();
    }

    private Optional<String> refundIdOf(String orderId) {
        return payments.sql("select refund_id from payment where order_id = ?")
                .param(orderId).query(String.class).optional();
    }

    private Optional<String> reservationStatusOf(String orderId) {
        return inventory.sql("select status from reservation where order_id = ?")
                .param(orderId).query(String.class).optional();
    }

    private Optional<String> trackingNumberOf(String orderId) {
        return shipping.sql("select tracking_number from shipment where order_id = ?")
                .param(orderId).query(String.class).optional();
    }

    private int availableOf(String sku) {
        return inventory.sql("select available from stock where sku = ?")
                .param(sku).query(Integer.class).single();
    }

    private long deadLetterCount() {
        return orders.sql("select count(*) from outbox where attempts >= 10")
                .query(Long.class).single();
    }
}
