package com.formation.eda.payment.domain;

import com.formation.eda.events.payment.PaymentDeclined;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * La regle d'autorisation. Le seul vrai metier de ce service.
 *
 * <p>Il n'y a pas de prestataire de paiement derriere : ce depot apprend l'architecture
 * evenementielle, pas l'integration d'un PSP. La regle est donc <b>deterministe et pilotable</b>,
 * et c'est exactement ce qu'il faut pour promener la saga sur chacun de ses chemins a la demande,
 * sur l'infra reelle, sans recompiler.
 *
 * <p>WHY deterministe et non aleatoire : un participant de saga recoit normalement deux fois le
 * meme evenement (le retry etage de la phase 4 le garantit). Une regle qui tirerait au hasard
 * pourrait decider l'inverse au second passage, et l'etat du systeme dependrait alors du nombre
 * de reessais — c'est-a-dire de la meteo du reseau.
 *
 * <p>WHY la regle ignore le temps et l'etat : elle est une fonction de ses arguments. Tout ce qui
 * se souvient (« cette commande a-t-elle deja une decision ? ») vit dans {@link PaymentLedger},
 * et tout ce qui a un effet vit dans le service applicatif. C'est ce decoupage qui rend cette
 * classe testable en microsecondes.
 */
public final class AuthorizationPolicy {

    /**
     * Marqueur dans l'identifiant client qui force un refus pour defaut de provision.
     *
     * <p>WHY dans l'identifiant client et non dans un en-tete ou une propriete : la saga se
     * declenche par {@code POST /orders}, qui ne traverse pas payment-service. Le seul canal
     * entre celui qui lance l'experience et ce service est <b>l'evenement lui-meme</b>. C'est la
     * une lecon de l'architecture evenementielle, pas un bricolage : on ne peut pas « passer un
     * parametre » a un consumer, on ne peut que lui envoyer un fait.
     */
    public static final String INSUFFICIENT_FUNDS_MARKER = "-nsf";

    /** Marqueur dans l'identifiant client qui force un refus de l'emetteur. */
    public static final String CARD_REFUSED_MARKER = "-ko";

    private final BigDecimal authorizationLimit;

    /**
     * @param authorizationLimit montant maximum autorise sans verification supplementaire,
     *                           <b>inclus</b>.
     */
    public AuthorizationPolicy(BigDecimal authorizationLimit) {
        this.authorizationLimit = Objects.requireNonNull(authorizationLimit, "authorizationLimit");
    }

    public PaymentDecision decide(String customerId, BigDecimal amount) {
        if (customerId != null && customerId.endsWith(INSUFFICIENT_FUNDS_MARKER)) {
            return PaymentDecision.decline(PaymentDeclined.INSUFFICIENT_FUNDS);
        }
        if (customerId != null && customerId.endsWith(CARD_REFUSED_MARKER)) {
            return PaymentDecision.decline(PaymentDeclined.CARD_REFUSED);
        }
        // compareTo et non equals : BigDecimal("500.00").equals(BigDecimal("500")) est FAUX
        // (l'echelle fait partie de l'egalite). Un plafond compare par equals laisserait passer
        // un montant egal ecrit avec une autre echelle.
        if (amount.compareTo(authorizationLimit) > 0) {
            return PaymentDecision.decline(PaymentDeclined.LIMIT_EXCEEDED);
        }
        return PaymentDecision.approve();
    }

    public BigDecimal authorizationLimit() {
        return authorizationLimit;
    }
}
