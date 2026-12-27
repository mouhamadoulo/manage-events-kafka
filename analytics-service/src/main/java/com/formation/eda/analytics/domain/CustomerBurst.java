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
 * detection avait raison. Le cout est reel — la taille de l'etat devient proportionnelle au
 * nombre de commandes et non constante — et il est borne par la fenetre.
 *
 * @param orderIds dans l'ordre ou la fenetre les a vues, qui est l'ordre de traitement et non
 *                 necessairement celui des horodatages : un record en retard s'ajoute a la fin.
 */
public record CustomerBurst(String customerId, List<String> orderIds, Instant firstAt,
                            Instant lastAt) {

    public CustomerBurst {
        orderIds = List.copyOf(Objects.requireNonNull(orderIds, "orderIds"));
    }

    /**
     * L'agregat vide.
     *
     * <p>Sans {@code customerId} : l'{@code Initializer} de Kafka Streams est un
     * {@code () -> V}, il ne recoit <b>jamais</b> la cle. Le client est lie au premier repli,
     * par {@link #forCustomer(String)}. Meme forme qu'en P9-T3 pour {@code StockPosition}.
     */
    public static CustomerBurst empty() {
        return new CustomerBurst(null, List.of(), null, null);
    }

    public static CustomerBurst empty(String customerId) {
        return new CustomerBurst(customerId, List.of(), null, null);
    }

    /** Lie l'agregat a sa cle, ou verifie qu'il ne change pas de client en route. */
    public CustomerBurst forCustomer(String key) {
        Objects.requireNonNull(key, "key");
        if (customerId == null) {
            return new CustomerBurst(key, orderIds, firstAt, lastAt);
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
        List<String> grown = new ArrayList<>(orderIds);
        grown.add(orderId);
        return new CustomerBurst(customerId, grown,
                firstAt == null || at.isBefore(firstAt) ? at : firstAt,
                lastAt == null || at.isAfter(lastAt) ? at : lastAt);
    }

    /**
     * Nombre de commandes retenues.
     *
     * <p>{@code @JsonIgnore} parce qu'un accesseur derive d'un record <b>fuit dans le JSON</b> —
     * le piege paye en phase 2, ou un {@code isRoot()} avait ajoute un champ {@code "root"} au
     * message publie. Ici le champ serait redondant avec {@code orderIds}, donc une occasion de
     * desaccord entre deux ecritures du meme fait.
     */
    @JsonIgnore
    public int count() {
        return orderIds.size();
    }
}
