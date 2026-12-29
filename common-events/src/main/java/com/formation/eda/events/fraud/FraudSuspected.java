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
 * @param orderCount  nombre <b>total</b> de commandes dans la fenetre. Ce n'est PAS la taille
 *                    d'{@code orderIds}, qui est tronquee : lire la liste a sa place
 *                    sous-compterait une grosse rafale, qui passerait alors sous un filtre de
 *                    gravite. C'est aussi ce qui permet de filtrer sans deserialiser la liste.
 * @param orderIds    un ECHANTILLON des commandes en cause, dans l'ordre ou la fenetre les a
 *                    vues, borne a {@value #MAX_SAMPLE}. C'est ce qui rend l'alerte actionnable
 *                    — « 5 commandes en 60 s » sans dire lesquelles n'est pas verifiable — et la
 *                    borne est ce qui empeche une rafale massive de produire un message
 *                    au-dela de {@code max.request.size}, donc d'arreter le detecteur au pire
 *                    moment. Quand {@code orderIds.size() < orderCount}, l'echantillon est
 *                    partiel, et le lecteur le voit en comparant les deux.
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

    /**
     * Taille maximale de l'echantillon d'identifiants porte par l'alerte.
     *
     * <p><b>Dans le code seulement, et pas dans le schema.</b> Ajouter un {@code maxItems} au
     * contrat serait le geste evident ; le Schema Registry le refuse
     * ({@code MAX_ITEMS_ADDED}, 409), parce qu'une borne est une <b>restriction</b>, donc une
     * evolution incompatible : un consumer ecrit pour l'ancien contrat accepte des listes plus
     * longues, mais un message deja publie pourrait ne plus valider. La borne attendra un topic
     * {@code .v2}. En attendant, c'est le producteur qui se limite, et le javadoc du champ le
     * dit a l'endroit ou un lecteur du contrat se poserait la question.
     */
    public static final int MAX_SAMPLE = 20;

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
        if (orderIds.isEmpty()) {
            // Une alerte qui ne cite aucune commande n'est pas verifiable.
            throw new IllegalArgumentException("orderIds ne peut pas etre vide");
        }
        if (orderIds.size() > MAX_SAMPLE) {
            throw new IllegalArgumentException("echantillon non borne : " + orderIds.size()
                    + " > " + MAX_SAMPLE);
        }
        if (orderIds.size() > orderCount) {
            // L'inverse est normal (echantillon tronque) ; celui-ci est un bug de comptage.
            throw new IllegalArgumentException("orderCount (" + orderCount + ") inferieur aux "
                    + orderIds.size() + " commandes citees");
        }
        if (windowEnd.isBefore(windowStart)) {
            throw new IllegalArgumentException("windowEnd est avant windowStart");
        }
    }

    /**
     * La rafale n'a pas de cause unique : voir le javadoc de la classe.
     */
    public static FraudSuspected detected(String customerId,
                                          int orderCount,
                                          List<String> orderIdSample,
                                          Instant windowStart,
                                          Instant windowEnd,
                                          int threshold) {
        return new FraudSuspected(
                EventEnvelope.root(TYPE, customerId, VERSION),
                customerId,
                orderCount,
                orderIdSample,
                windowStart,
                windowEnd,
                threshold);
    }

    /** Vrai quand l'alerte ne cite qu'une partie des commandes comptees. */
    public boolean sampleIsPartial() {
        return orderIds.size() < orderCount;
    }

    @Override
    public String partitionKey() {
        return customerId;
    }
}
