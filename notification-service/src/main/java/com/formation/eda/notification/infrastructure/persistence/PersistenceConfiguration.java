package com.formation.eda.notification.infrastructure.persistence;

import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Clock;
import java.time.Duration;

/**
 * Registre d'idempotence, branche sur la base {@code notifications}.
 *
 * <p>WHY ce bean est declare ici et non dans {@code common-kafka} : le registre depend de la
 * persistance du service. {@code spring-boot-starter-jdbc} y est {@code optional} — les 5
 * autres services n'ont pas de base — donc {@code common-kafka} ne peut pas supposer qu'un
 * {@link JdbcClient} existe. Une condition {@code @ConditionalOnBean(JdbcClient.class)} ne
 * reglerait rien : dans une configuration utilisateur, elle est evaluee AVANT les
 * auto-configurations, donc toujours fausse.
 *
 * <p><b>WHY {@code @EnableScheduling} est ici</b> : sans lui, le {@code @Scheduled} ci-dessous
 * serait <b>inerte et silencieux</b> — aucun avertissement au démarrage, la purge ne tournerait
 * jamais, et on ne le découvrirait qu'en voyant la table grossir. C'est la même famille de
 * pannes muettes que ce dépôt documente ailleurs : {@code @Transactional} sur une méthode non
 * publique, {@code @Component} hors du scan, {@code flyway-core} sans son auto-configuration.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class PersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    /**
     * @param retention rétention des marques d'idempotence. Défaut 30 jours, soit plus que les
     *                  7 jours de l'outbox : cette table borne la <b>fenêtre de
     *                  déduplication</b>, pas une preuve de diagnostic.
     */
    @Bean
    ProcessedEventMaintenance processedEventMaintenance(
            ProcessedEventStore processedEventStore,
            @Value("${eda.idempotence.retention:30d}") Duration retention) {
        return new ProcessedEventMaintenance(processedEventStore, retention, Clock.systemUTC());
    }

    /**
     * Un ordonnanceur dédié, à un thread.
     *
     * <p>WHY ni celui de Boot ni {@code retryPauseScheduler} : Boot ne crée son
     * {@code taskScheduler} que s'il n'existe <b>aucun</b> autre bean {@code TaskScheduler}, et
     * {@code ConsumerReliabilityConfiguration} en déclare déjà un. Omettre
     * {@code scheduler = ...} ferait donc tourner la purge sur le thread qui reprend les
     * partitions en pause : un {@code delete} de mille lignes retarderait un {@code resume}, et
     * le retry étagé de la phase 4 publierait en retard. Un {@code @Scheduled} sans
     * {@code scheduler} explicite est un pari sur les beans que le service déclarera plus tard.
     */
    @Bean
    ThreadPoolTaskScheduler idempotenceScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("idempotence-purge-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        return scheduler;
    }

    /**
     * Porte l'annotation, et rien d'autre.
     *
     * <p>{@code ProcessedEventMaintenance} reste ainsi appelable depuis un test sans contexte
     * Spring, et l'appel passe par le proxy, donc par la transaction.
     *
     * <p>{@code initialDelay} : au démarrage, la base sert les listeners, pas un balayage.
     */
    @Bean
    ProcessedEventPurgeTrigger processedEventPurgeTrigger(ProcessedEventMaintenance maintenance) {
        return new ProcessedEventPurgeTrigger(maintenance);
    }

    /** Déclencheur horaire de la purge. */
    public static class ProcessedEventPurgeTrigger {

        private final ProcessedEventMaintenance maintenance;

        ProcessedEventPurgeTrigger(ProcessedEventMaintenance maintenance) {
            this.maintenance = maintenance;
        }

        @Scheduled(
                fixedDelayString = "PT1H",
                initialDelayString = "PT1M",
                scheduler = "idempotenceScheduler")
        public void purge() {
            maintenance.purge();
        }
    }
}
