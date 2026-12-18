package com.formation.eda.notification.infrastructure.persistence;

import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * Purge du registre d'idempotence de ce service.
 *
 * <p>Sans elle, {@code processed_event} grossit d'une ligne par événement consommé et par
 * groupe, <b>pour toujours</b>. C'est la fuite lente que
 * {@code V1__processed_event.sql} annonçait : « la purge des lignes anciennes viendra avec la
 * métrique d'âge de la phase 5 (P5-T5) ».
 *
 * <p><b>WHY cette classe vit ici et non dans {@code common-kafka}</b>, alors que le SQL, lui, y
 * est resté (dans {@code ProcessedEventStore.purgeBefore}) : ce qui est spécifique au service
 * n'est pas la purge, c'est <b>son ordonnancement</b> — quel thread l'exécute, et à quelle
 * fréquence. {@code common-kafka} ne peut pas en décider : un service qui importe la fiabilité
 * de la phase 4 n'active pas forcément {@code @EnableScheduling}, et celui qui importe aussi
 * l'outbox a déjà deux ordonnanceurs en jeu. En phase 6, quatre services de plus auront ce
 * registre ; promouvoir cette classe sera alors un déplacement de dix lignes, pas du SQL.
 *
 * <p><b>Ce que purger signifie.</b> Cette table borne la <b>fenêtre de déduplication</b>.
 * Retirer une marque, c'est accepter de retraiter l'événement correspondant s'il revient — par
 * un rejeu depuis la DLT de la phase 4, par exemple. La rétention de trente jours est donc un
 * pari sur le délai au-delà duquel un rejeu tardif n'arrivera plus, et elle est volontairement
 * plus longue que les sept jours de l'outbox, qui ne garde, lui, qu'une preuve de diagnostic.
 */
public class ProcessedEventMaintenance {

    /**
     * Lot de purge borné.
     *
     * <p>WHY une borne : la première purge après des mois de fonctionnement supprimerait des
     * millions de lignes en une transaction — un verrou long et un WAL qui gonfle. Plusieurs
     * petits passages valent mieux, et le prochain tour reprend une heure plus tard.
     */
    static final int PURGE_BATCH = 1_000;

    private static final Logger log = LoggerFactory.getLogger(ProcessedEventMaintenance.class);

    private final ProcessedEventStore store;
    private final Duration retention;
    private final Clock clock;

    public ProcessedEventMaintenance(ProcessedEventStore store, Duration retention, Clock clock) {
        this.store = store;
        this.retention = retention;
        this.clock = clock;
    }

    /** @return le nombre de marques supprimées lors de ce passage. */
    @Transactional
    public int purge() {
        Instant threshold = clock.instant().minus(retention);
        int deleted = store.purgeBefore(threshold, PURGE_BATCH);
        if (deleted > 0) {
            log.info("purge processed_event : {} marque(s) posee(s) avant {} supprimee(s)",
                    deleted, threshold);
        }
        return deleted;
    }
}
