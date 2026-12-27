package com.formation.eda.analytics.api;

import com.formation.eda.analytics.domain.CustomerBurst;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Une fenetre de rafale, telle qu'elle est rendue par l'API.
 *
 * <p><b>Pourquoi une vue plutot que l'agregat lui-meme.</b> {@link CustomerBurst} porte deux
 * accesseurs derives annotes {@code @JsonIgnore} — {@code count()} et {@code truncated()} — parce
 * qu'un accesseur prefixe {@code is}/{@code get} sur un record <b>fuit dans le JSON</b> et aurait
 * ajoute un champ fantome au changelog du store. Rendre l'agregat tel quel depuis REST
 * marcherait donc, en silence, <b>sans le compte</b> : exactement le chiffre qui interesse un
 * humain. L'annotation est juste pour le store et fausse pour l'API ; d'ou une vue explicite, qui
 * decouple au passage le contrat HTTP de la forme interne de l'agregat.
 *
 * @param customerId      le client en cause
 * @param orderCount      le nombre TOTAL de commandes dans la fenetre, jamais la taille de
 *                        l'echantillon
 * @param orderIdSample   les identifiants retenus, bornes a {@link CustomerBurst#MAX_RETAINED_IDS}
 * @param sampleIsPartial vrai si l'echantillon ne cite pas toutes les commandes comptees
 * @param firstAt         l'instant de la premiere commande vue dans la fenetre
 * @param lastAt          l'instant de la derniere
 * @param windowStart     le debut de la fenetre, tel que le store l'indexe
 * @param windowEnd       sa fin, deduite de la taille de fenetre de la topologie
 */
public record BurstWindowView(
        String customerId,
        int orderCount,
        List<String> orderIdSample,
        boolean sampleIsPartial,
        Instant firstAt,
        Instant lastAt,
        Instant windowStart,
        Instant windowEnd) {

    /**
     * Construit la vue a partir d'une entree du store fenetre.
     *
     * @param burst       la valeur stockee
     * @param windowStart la cle temporelle rendue par le {@code WindowStoreIterator}
     * @param windowSize  la taille de fenetre de la topologie, le store ne rendant que le debut
     * @return la vue correspondante
     */
    public static BurstWindowView of(CustomerBurst burst, Instant windowStart,
            Duration windowSize) {
        return new BurstWindowView(
                burst.customerId(),
                burst.count(),
                burst.orderIds(),
                burst.truncated(),
                burst.firstAt(),
                burst.lastAt(),
                windowStart,
                windowStart.plus(windowSize));
    }
}
