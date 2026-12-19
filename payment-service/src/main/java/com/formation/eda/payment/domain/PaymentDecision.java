package com.formation.eda.payment.domain;

/**
 * Resultat de la regle d'autorisation. Deux etats, et un seul porte un motif.
 *
 * @param approved      vrai si le paiement est autorise
 * @param declineReason motif de refus, {@code null} si autorise. L'une des constantes de
 *                      {@code PaymentDeclined} — jamais du texte libre : un consumer qui
 *                      aiguille sur une formulation casse au premier reformulage.
 */
public record PaymentDecision(boolean approved, String declineReason) {

    public PaymentDecision {
        if (approved && declineReason != null) {
            throw new IllegalArgumentException("un paiement autorise n'a pas de motif de refus");
        }
        if (!approved && (declineReason == null || declineReason.isBlank())) {
            throw new IllegalArgumentException("un refus doit porter un motif");
        }
    }

    /**
     * WHY {@code approve} et non {@code approved} : une fabrique statique homonyme d'un
     * accesseur de record ne compile pas — {@code invalid accessor method in record}. Le
     * compilateur voit la methode comme une tentative de redefinir {@code approved()} avec un
     * mauvais type de retour.
     */
    public static PaymentDecision approve() {
        return new PaymentDecision(true, null);
    }

    public static PaymentDecision decline(String reason) {
        return new PaymentDecision(false, reason);
    }
}
