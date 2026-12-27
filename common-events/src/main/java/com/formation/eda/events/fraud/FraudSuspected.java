package com.formation.eda.events.fraud;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Un client a passe trop de commandes en trop peu de temps.
 *
 * <p><b>Une suspicion, pas un verdict.</b> Le nom est au passe comme tout evenement, mais il dit
 * {@code Suspected} et non {@code FraudDetected} : la detection est statistique, elle porte sur
 * une fenetre glissante, et rien ici ne sait si le client est un fraudeur ou un acheteur presse.
 * Aucun service ne doit bloquer une commande sur ce seul fait. C'est le pendant exact de
 * {@code StockCheck} en P9-T4, qui n'autorise rien : un read-side produit des indications, les
 * decisions appartiennent aux services qui tiennent les verrous.
 *
 * <p><b>Pourquoi une enveloppe RACINE, et c'est le point de modelisation de P9-T5.</b> Les trois
 * fabriques d'{@link EventEnvelope} supposent toutes <b>une</b> affaire. Or une rafale en couvre
 * {@code N} : {@code N} commandes, {@code N} sagas, {@code N} correlationId differents.
 * {@link EventEnvelope#causedBy} designerait une cause parmi {@code N} — mensonge par omission,
 * et le choix serait arbitraire. {@link EventEnvelope#continuing} rattacherait l'alerte a une
 * seule de ces affaires, alors qu'elle n'appartient a aucune et les concerne toutes. Reste
 * {@link EventEnvelope#root} : l'alerte est un <b>fait nouveau</b>, derive de plusieurs affaires
 * et membre d'aucune, qui ouvre sa propre trace. Le lien vers les commandes n'est pas perdu pour
 * autant — il est dans {@code orderIds}, en clair, ou il est lisible par un humain plutot que
 * cache dans un en-tete qui ne pourrait en designer qu'une.
 *
 * <p>La cle de partition est le {@code customerId} : le fait appartient au client, et deux
 * alertes du meme client doivent rester ordonnees.
 *
 * @param orderCount  nombre de commandes dans la fenetre. Redondant avec {@code orderIds.size()},
 *                    et volontairement : un lecteur qui filtre sur la gravite ne doit pas avoir a
 *                    deserialiser une liste pour connaitre un seuil franchi.
 * @param orderIds    les commandes en cause, dans l'ordre ou la fenetre les a vues. C'est ce qui
 *                    rend l'alerte actionnable : « 5 commandes en 60 s » sans dire lesquelles
 *                    n'est pas verifiable par celui qui la recoit.
 * @param windowStart debut de la fenetre glissante, en <b>temps d'evenement</b> et non de
 *                    traitement — l'alerte doit designer le moment ou le client a commande, pas
 *                    celui ou on s'en est apercu.
 * @param threshold   le seuil qui a ete franchi. Dans l'evenement parce qu'il est
 *                    <b>configurable</b> : sans lui, une alerte relue six mois plus tard ne dit
 *                    pas si 3 commandes etaient beaucoup.
 */
public record FraudSuspected(
        EventEnvelope envelope,
        String customerId,
        int orderCount,
        List<String> orderIds,
        Instant windowStart,
        Instant windowEnd,
        int threshold) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "FraudSuspected";

    public FraudSuspected {
        Objects.requireNonNull(envelope, "envelope");
        if (customerId == null || customerId.isBlank()) {
            throw new IllegalArgumentException("customerId ne peut pas etre vide");
        }
        Objects.requireNonNull(orderIds, "orderIds");
        orderIds = List.copyOf(orderIds);
        Objects.requireNonNull(windowStart, "windowStart");
        Objects.requireNonNull(windowEnd, "windowEnd");
        if (threshold < 2) {
            // WHY: un seuil de 1 ferait une alerte par commande, donc du bruit pur, et un seuil
            // de 0 une alerte sans commande. Le plus petit seuil qui signifie « rafale » est 2.
            throw new IllegalArgumentException("threshold doit etre >= 2, recu : " + threshold);
        }
        if (orderCount < threshold) {
            // WHY: un evenement dont le compte n'atteint pas son propre seuil est un bug de
            // filtrage qui se lirait comme une alerte legitime, et ferait suspecter un client
            // pour un comportement normal.
            throw new IllegalArgumentException("orderCount (" + orderCount
                    + ") n'atteint pas threshold (" + threshold + ") : ce n'est pas une rafale");
        }
        if (orderIds.size() != orderCount) {
            throw new IllegalArgumentException("orderCount (" + orderCount
                    + ") ne correspond pas aux " + orderIds.size() + " commandes citees");
        }
        if (windowEnd.isBefore(windowStart)) {
            throw new IllegalArgumentException("windowEnd est avant windowStart");
        }
    }

    /**
     * La rafale n'a pas de cause unique : voir le javadoc de la classe.
     */
    public static FraudSuspected detected(String customerId,
                                          List<String> orderIds,
                                          Instant windowStart,
                                          Instant windowEnd,
                                          int threshold) {
        return new FraudSuspected(
                EventEnvelope.root(TYPE, customerId, VERSION),
                customerId,
                orderIds.size(),
                orderIds,
                windowStart,
                windowEnd,
                threshold);
    }

    @Override
    public String partitionKey() {
        return customerId;
    }
}
