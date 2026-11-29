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
 * @param idempotenceRetention  duree de conservation de {@code processed_event}. Plus longue
 *                              que celle de l'outbox, parce qu'elle borne la fenetre de
 *                              deduplication : purger trop tot, c'est accepter de retraiter un
 *                              rejeu tardif.
 */
@ConfigurationProperties("eda.outbox")
public record OutboxProperties(

        @DefaultValue("500ms") Duration pollInterval,
        @DefaultValue("100") int batchSize,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("7d") Duration retention,
        @DefaultValue("30d") Duration idempotenceRetention) {

    public OutboxProperties {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize doit etre >= 1, recu : " + batchSize);
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts doit etre >= 1, recu : " + maxAttempts);
        }
    }
}
