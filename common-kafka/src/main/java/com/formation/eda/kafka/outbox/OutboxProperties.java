package com.formation.eda.kafka.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * Reglages de l'outbox, prefixe {@code eda.outbox}.
 *
 * @param pollInterval          intervalle entre deux tours de publication. Il borne la LATENCE
 *                              de publication : un evenement attend en moyenne la moitie de
 *                              cette duree avant de partir. C'est le prix du polling, et
 *                              l'argument principal de l'ADR-003 en faveur du CDC en
 *                              production.
 * @param batchSize             nombre maximum de lignes examinees par tour. Borne la memoire
 *                              d'un tour, pas le debit : un tour qui remplit son lot est
 *                              immediatement suivi d'un autre.
 * @param maxAttempts           au-dela, la ligne passe en quarantaine et son agregat est mis de
 *                              cote. Une ligne qui echoue dix fois de suite n'echoue pas par
 *                              hasard.
 * @param retention             duree de conservation des lignes publiees. WHY les garder : une
 *                              ligne publiee est la seule preuve LOCALE de ce qui est parti,
 *                              et c'est ce qu'on regarde quand un consumer pretend n'avoir
 *                              rien recu.
 *
 * <p>{@code retryBackoff}, {@code retryBackoffMax} et {@code retryJitter} bornent le report d'une
 * ligne dont l'echec est TRANSITOIRE (P11-T7) : le delai vaut {@code retryBackoff × 2^(n-1)},
 * plafonne a {@code retryBackoffMax}, plus un tirage dans {@code ±retryJitter}. Le jitter existe
 * pour la meme raison que celui du backoff consumer : sans lui, N instances du meme service
 * reessaient a la meme milliseconde, donc se jettent ensemble sur un broker qui revient a peine.
 *
 * <p>La retention de {@code processed_event} n'est PAS ici, bien que le plan l'y ait prevue :
 * cette table est celle du registre d'idempotence de la phase 4, et les services qui l'ont
 * sans avoir d'outbox ({@code notification-service} aujourd'hui) ne lisent pas ce prefixe. Elle
 * vit sous {@code eda.idempotence.retention}, la ou sa purge est cablee.
 */
@ConfigurationProperties("eda.outbox")
public record OutboxProperties(

        @DefaultValue("500ms") Duration pollInterval,
        @DefaultValue("100") int batchSize,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("7d") Duration retention,
        @DefaultValue("1s") Duration retryBackoff,
        @DefaultValue("1m") Duration retryBackoffMax,
        @DefaultValue("250ms") Duration retryJitter) {

    public OutboxProperties {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize doit etre >= 1, recu : " + batchSize);
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts doit etre >= 1, recu : " + maxAttempts);
        }
        if (retryBackoff.isNegative() || retryBackoff.isZero()) {
            throw new IllegalArgumentException("retryBackoff doit etre > 0, recu : " + retryBackoff);
        }
        // WHY ce controle : un plafond inferieur a la base rendrait le delai DECROISSANT avec
        // les tentatives, et rien ne le signalerait — le report existerait sans reporter.
        if (retryBackoffMax.compareTo(retryBackoff) < 0) {
            throw new IllegalArgumentException(
                    "retryBackoffMax doit etre >= retryBackoff, recu : " + retryBackoffMax);
        }
        if (retryJitter.isNegative()) {
            throw new IllegalArgumentException("retryJitter doit etre >= 0, recu : " + retryJitter);
        }
    }
}
