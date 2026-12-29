package com.formation.eda.payment.domain;

import com.formation.eda.events.payment.PaymentDeclined;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le resultat de la regle d'autorisation, <b>sans Kafka ni base</b> (P10-T1).
 *
 * <p>{@code AuthorizationPolicyTest} verifie <i>quelle</i> decision la regle prend ; ce test-ci
 * verifie que la decision elle-meme ne peut pas etre <b>incoherente</b>. Les deux etats sont
 * exclusifs par construction, et c'est ce qui permet au service d'aiguiller sur le seul
 * {@code approved()} sans jamais avoir a se demander si un motif traine a cote.
 *
 * <p><b>Le cas qui compte : un refus sans motif.</b> Il traverserait le service, et
 * {@code PaymentDeclined} partirait avec un motif nul ou vide — donc un consumer qui aiguille sur
 * le motif tomberait sur son cas par defaut, pour un refus parfaitement reel. Le constructeur
 * compact est le seul endroit ou ce trou se ferme : apres lui, plus rien ne regarde la coherence
 * du couple.
 */
@DisplayName("PaymentDecision, deux etats exclusifs")
class PaymentDecisionTest {

    @Test
    @DisplayName("une autorisation n'a pas de motif")
    void anApprovalCarriesNoReason() {
        PaymentDecision decision = PaymentDecision.approve();

        assertThat(decision.approved()).isTrue();
        assertThat(decision.declineReason()).isNull();
    }

    @Test
    @DisplayName("un refus porte son motif")
    void aDeclineCarriesItsReason() {
        PaymentDecision decision = PaymentDecision.decline(PaymentDeclined.LIMIT_EXCEEDED);

        assertThat(decision.approved()).isFalse();
        assertThat(decision.declineReason()).isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
    }

    @Test
    @DisplayName("une autorisation AVEC motif est refusee a la construction")
    void anApprovalWithAReasonIsRejected() {
        // L'etat le plus trompeur des deux : il se lit « autorise », donc le service publierait un
        // PaymentAuthorized, et le motif de refus ne serait jamais relu par personne.
        assertThatThrownBy(() -> new PaymentDecision(true, PaymentDeclined.LIMIT_EXCEEDED))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("autorise");
    }

    @Test
    @DisplayName("un refus SANS motif est refuse, blanc compris")
    void aDeclineWithoutAReasonIsRejected() {
        for (String blank : new String[] {null, "", "   "}) {
            assertThatThrownBy(() -> new PaymentDecision(false, blank))
                    .as("motif = %s", blank == null ? "null" : "\"" + blank + "\"")
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("motif");
        }
    }

    @Test
    @DisplayName("le motif est une CONSTANTE du contrat, pas du texte libre")
    void theReasonIsAContractConstant() {
        // Rien, dans le type, n'empeche une phrase ; c'est une convention. Ce test la rend
        // visible : un consumer qui aiguille sur une formulation casse au premier reformulage,
        // et le contrat n'a que ces motifs-la a offrir.
        assertThat(PaymentDecision.decline(PaymentDeclined.LIMIT_EXCEEDED).declineReason())
                .isIn(PaymentDeclined.LIMIT_EXCEEDED, PaymentDeclined.CARD_REFUSED,
                        PaymentDeclined.INSUFFICIENT_FUNDS);
    }
}
