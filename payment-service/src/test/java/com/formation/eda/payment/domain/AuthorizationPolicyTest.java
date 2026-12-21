package com.formation.eda.payment.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La decision d'autorisation, testee sans base, sans Kafka, sans Spring.
 *
 * <p>WHY la regle est une classe a part et non deux {@code if} dans le listener : c'est la seule
 * partie de ce service qui soit du <b>metier</b>. Tout le reste (idempotence, outbox, retry) est
 * de la plomberie. Les separer permet de tester la regle en microsecondes et de la faire varier
 * dans les experiences de la phase 6 sans toucher a la plomberie.
 */
class AuthorizationPolicyTest {

    private final AuthorizationPolicy policy =
            new AuthorizationPolicy(new BigDecimal("500.00"));

    @Test
    @DisplayName("sous le plafond, le paiement est autorise")
    void authorizesUnderTheLimit() {
        PaymentDecision decision = policy.decide("customer-7", new BigDecimal("499.99"));

        assertThat(decision.approved()).isTrue();
        assertThat(decision.declineReason()).isNull();
    }

    @Test
    @DisplayName("au plafond exactement, le paiement est encore autorise")
    void theLimitItselfIsAllowed() {
        // Le test de la borne, parce que « > » et « >= » se confondent a la relecture et que
        // l'erreur ne se verrait que sur un montant precis.
        assertThat(policy.decide("customer-7", new BigDecimal("500.00")).approved()).isTrue();
    }

    @Test
    @DisplayName("au-dessus du plafond, refus LIMIT_EXCEEDED")
    void declinesAboveTheLimit() {
        PaymentDecision decision = policy.decide("customer-7", new BigDecimal("500.01"));

        assertThat(decision.approved()).isFalse();
        assertThat(decision.declineReason()).isEqualTo("LIMIT_EXCEEDED");
    }

    @Test
    @DisplayName("les clients de demonstration declenchent un refus previsible")
    void demoCustomersAreDeclinedPredictably() {
        // WHY des marqueurs dans l'identifiant client : la saga doit pouvoir etre promenee sur
        // son chemin d'echec A LA DEMANDE, sur l'infra reelle, sans modifier le code ni la
        // configuration. Un refus aleatoire rendrait toute verification non reproductible.
        assertThat(policy.decide("customer-nsf", new BigDecimal("10.00")))
                .returns(false, PaymentDecision::approved)
                .returns("INSUFFICIENT_FUNDS", PaymentDecision::declineReason);

        assertThat(policy.decide("customer-ko", new BigDecimal("10.00")))
                .returns(false, PaymentDecision::approved)
                .returns("CARD_REFUSED", PaymentDecision::declineReason);
    }

    @Test
    @DisplayName("la decision est deterministe : meme entree, meme sortie")
    void theDecisionIsDeterministic() {
        // WHY ce test : un participant de saga peut recevoir DEUX fois le meme OrderPlaced (le
        // retry etage de la phase 4 le garantit). Si la regle tirait un nombre au hasard, le
        // deuxieme passage pourrait decider l'inverse du premier — et l'etat du service
        // dependrait alors du nombre de reessais.
        for (int i = 0; i < 100; i++) {
            assertThat(policy.decide("customer-7", new BigDecimal("250.00")).approved()).isTrue();
        }
    }
}
