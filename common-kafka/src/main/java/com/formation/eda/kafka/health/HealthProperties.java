package com.formation.eda.kafka.health;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Reglages des indicateurs de sante, prefixe {@code eda.health} (P11-T6).
 *
 * @param brokerTimeout  delai au-dela duquel le broker est declare injoignable. WHY court : un
 *                       sondage de sante qui attend 60 s ne repond pas a la question posee — un
 *                       orchestrateur a deja conclu, et une sonde qui depasse son propre delai
 *                       d'attente est indiscernable d'un service bloque.
 * @param cacheTtl       duree pendant laquelle un verdict est reutilise. WHY : chaque verdict
 *                       coute des allers-retours au broker, et {@code /actuator/health} est
 *                       appele par l'orchestrateur, la supervision et les humains a la fois.
 *                       Zero desactive le cache.
 * @param maxLag         retard total tolere, toutes partitions confondues, avant de degrader.
 *                       Ce n'est PAS un seuil d'alerte (celui de P11-T3 vit dans Prometheus) :
 *                       c'est le point ou le service cesse de pretendre qu'il suit le flux.
 * @param maxPending     nombre de lignes d'outbox en attente tolere avant de degrader.
 * @param maxOldestAge   age de la plus vieille ligne en attente tolere. WHY un age EN PLUS d'un
 *                       nombre : mille lignes ecrites a l'instant sont une rafale, une seule
 *                       ligne vieille d'une heure est une panne. Le nombre seul confond les deux.
 */
@ConfigurationProperties("eda.health")
public record HealthProperties(

        @DefaultValue("2s") Duration brokerTimeout,
        @DefaultValue("5s") Duration cacheTtl,
        @DefaultValue("1000") long maxLag,
        @DefaultValue("500") long maxPending,
        @DefaultValue("5m") Duration maxOldestAge) {

    public HealthProperties {
        if (brokerTimeout.isZero() || brokerTimeout.isNegative()) {
            throw new IllegalArgumentException("eda.health.broker-timeout doit etre positif");
        }
        if (maxLag < 0 || maxPending < 0) {
            throw new IllegalArgumentException("les seuils de sante ne peuvent pas etre negatifs");
        }
    }
}
