package com.formation.eda.order.api;

import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code GET /orders/{id}} (P8-T5).
 *
 * <p>Le contrat que ces tests tiennent n'est pas « le endpoint rend du JSON » : c'est qu'il ne
 * consulte <b>que</b> la projection, et qu'il dit la verite quand celle-ci n'a pas encore rattrape
 * l'ecriture.
 * <p>Depuis P12-T8 ces appels portent un jeton : le service refuse par defaut, donc un
 * {@code perform} nu rend 401 et n'atteint jamais le controleur. Le jeton est pose par le
 * post-processeur {@code jwt()}, qui court-circuite le decodeur — ce qui est exactement ce qu'on
 * veut ici, ces tests portant sur le controleur et non sur l'authentification.
 */
// WHY le contexte COMPLET et non @WebMvcTest : la tranche web ne configure pas Kafka, et les
// configurations de common-kafka importees par ce service exigent un ProducerFactory — le contexte
// echoue sur « No qualifying bean of type ProducerFactory ». La forme ci-dessous est celle qui
// tient dans ce depot (cf. OrderServiceApplicationTest), et chacune de ses proprietes evite un
// degat precis, deja paye :
//   - flyway desactive : c'est le seul composant qui exigerait une base AU DEMARRAGE ;
//   - listeners a l'arret : sinon ce test ouvre neuf conteneurs sur le VRAI broker, rejoue trois
//     topics et ecrit dans la base de developpement ;
//   - les deux delais initiaux a 1h : un fixedDelay part IMMEDIATEMENT au demarrage du contexte,
//     et sans ces lignes ce test publierait les lignes d'outbox en attente de la base de
//     developpement, et ANNULERAIT ses commandes en attente (CLAUDE.md §5). Une annulation ne se
//     defait pas.
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.saga.initial-delay=1h",
        "eda.outbox.initial-delay=1h"})
@AutoConfigureMockMvc
@DisplayName("GET /orders/{id}")
class OrderQueryControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderSummaryStore summaries;

    private static OrderSummary summary(OrderStatus status) {
        return new OrderSummary("order-1", "customer-7", status,
                new BigDecimal("120.00"), "EUR", 2,
                status == OrderStatus.COMPLETED ? "shipment-9" : null,
                status == OrderStatus.CANCELLED ? "PAYMENT_DECLINED" : null,
                2);
    }

    @Test
    @DisplayName("une commande projetee est rendue en 200")
    /**
     * Le jeton du PROPRIETAIRE de la commande stubee.
     *
     * <p>WHY nommer ce jeton plutot que prendre {@code jwt()} nu : depuis que la lecture filtre sur
     * l'appartenance (P12-T8), le sujet du jeton doit coincider avec le {@code customerId} du
     * resume, sans quoi tous les cas « 200 » de cette classe deviendraient des 404 — et ils le
     * deviendraient en ayant l'air de tester l'absence de projection.
     */
    private static org.springframework.test.web.servlet.request.RequestPostProcessor owner() {
        return jwt().jwt(builder -> builder.subject("customer-7"));
    }

    @Test
    @DisplayName("la commande d'un AUTRE client rend 404, jamais 403")
    void anotherCustomersOrderIsIndistinguishableFromAnAbsentOne() throws Exception {
        when(summaries.find("order-1")).thenReturn(Optional.of(summary(OrderStatus.PENDING_PAYMENT)));

        // WHY asserter le 404 ET l'absence du customerId dans le corps : le statut est la fuite
        // principale, mais un ProblemDetail qui nommerait le proprietaire la rouvrirait par la
        // porte de derriere. Et 403 serait l'aveu exact que l'IDOR cherche : « cette commande
        // existe, elle n'est pas a vous ».
        String corps = mockMvc.perform(get("/orders/order-1")
                        .with(jwt().jwt(builder -> builder.subject("customer-999"))))
                .andExpect(status().isNotFound())
                .andReturn().getResponse().getContentAsString();

        org.assertj.core.api.Assertions.assertThat(corps).doesNotContain("customer-7");
    }

    @Test
    @DisplayName("un jeton sans sujet exploitable rend 403, pas 500")
    void aTokenWithoutAUsableSubjectIsRefused() throws Exception {
        // Ce controleur a besoin de SON PROPRE @ExceptionHandler : l'annotation est locale au
        // controleur, donc celui d'OrderController ne couvre pas cette route. Sans lui, 500.
        mockMvc.perform(get("/orders/order-1")
                        .with(jwt().jwt(builder -> builder.subject("a b"))))
                .andExpect(status().isForbidden());

        verify(summaries, never()).find(any());
    }

    @Test
    void aProjectedOrderIsReturned() throws Exception {
        when(summaries.find("order-1")).thenReturn(Optional.of(summary(OrderStatus.COMPLETED)));

        mockMvc.perform(get("/orders/order-1").with(owner()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value("order-1"))
                .andExpect(jsonPath("$.customerId").value("customer-7"))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.currency").value("EUR"))
                .andExpect(jsonPath("$.lineCount").value(2))
                .andExpect(jsonPath("$.shipmentId").value("shipment-9"))
                .andExpect(jsonPath("$.version").value(2));
    }

    @Test
    @DisplayName("le montant garde son ECHELLE dans le JSON")
    void theAmountKeepsItsScaleInTheJson() throws Exception {
        // Le piege de monnaie de ce depot, a son dernier etage : un montant de 120,00 EUR serti en
        // "120.0" ou en 1.2E+2 reste un JSON valide et un nombre juste, mais ce n'est plus le
        // montant qu'on a facture. jsonPath compare des nombres apres conversion, donc il ne verrait
        // PAS la difference : il faut lire la chaine du corps.
        when(summaries.find("order-1"))
                .thenReturn(Optional.of(summary(OrderStatus.PENDING_PAYMENT)));

        mockMvc.perform(get("/orders/order-1").with(owner()))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("\"totalAmount\":120.00")));
    }

    @Test
    @DisplayName("une commande sans projection rend 404, avec un detail qui NE TRANCHE PAS")
    void anUnprojectedOrderGives404() throws Exception {
        // LE point de cette tache. Le client vient peut-etre de recevoir 202 sur son POST : son
        // ordre existe, et la lecture ne le sait pas encore. Un 404 sec se lirait « cette commande
        // n'existe pas », ce qui serait faux. Le detail doit donc enoncer les DEUX possibilites,
        // parce que le cote lecture ne peut pas les distinguer — et qu'aller le demander a l'event
        // store recouplerait les deux cotes que cette phase separe.
        when(summaries.find("order-inconnue")).thenReturn(Optional.empty());

        mockMvc.perform(get("/orders/order-inconnue").with(owner()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Commande absente de la projection"))
                .andExpect(jsonPath("$.detail").value(
                        org.hamcrest.Matchers.containsString("n'a pas encore")));
    }

    @Test
    @DisplayName("une commande annulee porte son motif et aucune expedition")
    void aCancelledOrderCarriesItsReason() throws Exception {
        when(summaries.find("order-1")).thenReturn(Optional.of(summary(OrderStatus.CANCELLED)));

        mockMvc.perform(get("/orders/order-1").with(owner()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.cancellationReason").value("PAYMENT_DECLINED"))
                .andExpect(jsonPath("$.shipmentId").doesNotExist());
    }

    @Test
    @DisplayName("la lecture ne declenche AUCUNE projection")
    void readingNeverTriggersAProjection() throws Exception {
        // Le reflexe « la projection manque, projetons-la a la volee » transformerait chaque GET en
        // rejeu d'histoire, ferait de la lecture un chemin d'ecriture, et rendrait le temps de
        // reponse proportionnel a la longueur de l'histoire. C'est exactement ce que P8-T4 et
        // P8-T7 existent pour eviter.
        when(summaries.find(any())).thenReturn(Optional.empty());

        mockMvc.perform(get("/orders/order-inconnue").with(owner())).andExpect(status().isNotFound());

        verify(summaries, never()).save(any());
        verify(summaries, never()).clear();
    }
}
