package com.formation.eda.analytics.domain;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Les commandes d'un client vues dans une fenetre glissante.
 *
 * <p>Agregat <b>interne</b> a la topologie de detection : il vit dans un state store et son
 * changelog, et n'entre pas au Schema Registry (voir {@code InternalJsonSerde}).
 *
 * <p><b>Pourquoi retenir les identifiants et pas seulement un compteur.</b> {@code count()} de
 * Kafka Streams aurait suffi a declencher le seuil, et aurait rendu un {@code Long}. Mais
 * l'alerte doit etre <b>verifiable</b> par qui la recoit : « 5 commandes en 60 s » sans dire
 * lesquelles n'est pas actionnable, et ne permet meme pas de constater apres coup que la
 * detection avait raison.
 *
 * <p><b>Pourquoi la liste est BORNEE, et ce que cela evite.</b> « Borne par la fenetre » est une
 * illusion de confort : rien ne limite le nombre de commandes qu'un client passe en une minute.
 * Et le cout ne croit pas lineairement — une fenetre glissante cree jusqu'a deux fenetres par
 * record, chacune portant sa propre copie de la liste, donc l'etat est <b>quadratique</b> en
 * nombre de commandes. Sur ce poste le store est de surcroit en memoire (RocksDB ne se charge
 * pas en ARM64), donc rien ne le borne cote disque non plus. Le plus franc des symptomes
 * arriverait avant la saturation : une alerte portant des dizaines de milliers d'identifiants
 * depasse {@code max.request.size} (1 Mo par defaut), le producteur leve, et le moteur Kafka
 * Streams s'arrete — le detecteur mourrait exactement quand il y a le plus a detecter.
 *
 * <p>{@link #MAX_RETAINED_IDS} identifiants suffisent a rendre l'alerte verifiable ; au-dela,
 * {@link #count()} continue de compter. L'alerte dit donc « 4 000 commandes, en voici 20 », ce
 * qui est honnete et tient dans un message.
 *
 * @param orderIds dans l'ordre ou la fenetre les a vues, qui est l'ordre de traitement et non
 *                 necessairement celui des horodatages : un record en retard s'ajoute a la fin.
 *                 <b>Tronquee</b> a {@link #MAX_RETAINED_IDS}.
 * @param total    nombre total de commandes vues, <b>y compris</b> celles dont l'identifiant n'a
 *                 pas ete retenu. C'est lui qui declenche le seuil, jamais la taille de la liste.
 */
public record CustomerBurst(String customerId, List<String> orderIds, int total, Instant firstAt,
                            Instant lastAt) {

    /**
     * Combien d'identifiants l'agregat retient au plus.
     *
     * <p>Vingt : assez pour qu'un humain verifie l'alerte a la main, assez peu pour qu'un
     * message reste petit meme multiplie par le nombre de fenetres d'une rafale.
     */
    public static final int MAX_RETAINED_IDS = 20;

    public CustomerBurst {
        orderIds = List.copyOf(Objects.requireNonNull(orderIds, "orderIds"));
        if (orderIds.size() > MAX_RETAINED_IDS) {
            throw new IllegalArgumentException(
                    "liste non bornee : " + orderIds.size() + " > " + MAX_RETAINED_IDS);
        }
        if (total < orderIds.size()) {
            throw new IllegalArgumentException(
                    "total (" + total + ") inferieur aux " + orderIds.size() + " ids retenus");
        }
    }

    /**
     * L'agregat vide.
     *
     * <p>Sans {@code customerId} : l'{@code Initializer} de Kafka Streams est un
     * {@code () -> V}, il ne recoit <b>jamais</b> la cle. Le client est lie au premier repli,
     * par {@link #forCustomer(String)}. Meme forme qu'en P9-T3 pour {@code StockPosition}.
     */
    public static CustomerBurst empty() {
        return new CustomerBurst(null, List.of(), 0, null, null);
    }

    public static CustomerBurst empty(String customerId) {
        return new CustomerBurst(customerId, List.of(), 0, null, null);
    }

    /** Lie l'agregat a sa cle, ou verifie qu'il ne change pas de client en route. */
    public CustomerBurst forCustomer(String key) {
        Objects.requireNonNull(key, "key");
        if (customerId == null) {
            return new CustomerBurst(key, orderIds, total, firstAt, lastAt);
        }
        if (!customerId.equals(key)) {
            // WHY: un agregat qui change de client en cours de route signalerait un defaut de
            // partitionnement, et produirait une alerte attribuee au mauvais client — pire
            // qu'une alerte manquante.
            throw new IllegalStateException(
                    "rafale de " + customerId + " repliee sous la cle " + key);
        }
        return this;
    }

    /** Ajoute une commande. L'instant est celui de l'evenement, pas du traitement. */
    public CustomerBurst with(String orderId, Instant at) {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(at, "at");
        if (orderIds.contains(orderId)) {
            // WHY: une topologie peut revoir un record (rejeu, reequilibrage). Compter deux fois
            // la meme commande ferait franchir le seuil a un client qui n'a rien fait de plus,
            // et l'alerte serait indefendable puisqu'elle citerait deux fois le meme identifiant.
            return this;
        }
        List<String> grown = orderIds;
        if (orderIds.size() < MAX_RETAINED_IDS) {
            grown = new ArrayList<>(orderIds);
            grown.add(orderId);
        }
        return new CustomerBurst(customerId, grown, total + 1,
                firstAt == null || at.isBefore(firstAt) ? at : firstAt,
                lastAt == null || at.isAfter(lastAt) ? at : lastAt);
    }

    /**
     * Nombre de commandes vues, et <b>non</b> la taille de la liste, qui est tronquee.
     *
     * <p>{@code @JsonIgnore} parce qu'un accesseur derive d'un record <b>fuit dans le JSON</b> —
     * le piege paye en phase 2, ou un {@code isRoot()} avait ajoute un champ {@code "root"} au
     * message publie. Ici il serait de surcroit redondant avec {@code total}.
     *
     * <p>Lire la taille de {@code orderIds} a sa place serait le defaut naturel, et il
     * <b>sous-compterait</b> au-dela du plafond : une rafale de mille commandes passerait pour
     * une rafale de vingt, donc sous le radar d'un filtre sur la gravite.
     */
    @JsonIgnore
    public int count() {
        return total;
    }

    /** Vrai quand des identifiants ont ete omis : l'alerte doit alors le dire. */
    @JsonIgnore
    public boolean truncated() {
        return total > orderIds.size();
    }
}
