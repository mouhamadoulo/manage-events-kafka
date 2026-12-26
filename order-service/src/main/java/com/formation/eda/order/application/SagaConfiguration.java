package com.formation.eda.order.application;

import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.OrderSagaStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;

/** Cablage de la machine a etats de la saga, et de la seule chose qu'aucun evenement ne declenche. */
@Configuration(proxyBeanMethods = false)
public class SagaConfiguration {

    @Bean
    AdvanceOrderService advanceOrderService(OrderSagaStore orders, OutboxWriter outbox,
                                            OrderEventAppender history) {
        return new AdvanceOrderService(orders, outbox, history);
    }

    /**
     * @param timeout duree sans changement d'etat au-dela de laquelle une commande est declaree
     *                abandonnee. Reglable par variable d'environnement : promener la saga sur son
     *                chemin d'expiration ne doit pas demander d'attendre un quart d'heure.
     * @param batchSize nombre maximal de commandes annulees par tour. Borne la transaction, donc
     *                  la duree des verrous.
     */
    @Bean
    SagaTimeoutService sagaTimeoutService(OrderSagaStore orders,
                                          OutboxWriter outbox,
                                          OrderEventAppender history,
                                          @Value("${eda.saga.timeout:15m}") Duration timeout,
                                          @Value("${eda.saga.batch-size:100}") int batchSize) {
        return new SagaTimeoutService(orders, outbox, history, timeout, batchSize);
    }

    @Bean
    SagaTimeoutTrigger sagaTimeoutTrigger(SagaTimeoutService sagaTimeoutService) {
        return new SagaTimeoutTrigger(sagaTimeoutService);
    }

    /**
     * Son propre ordonnanceur, et pas celui de l'outbox.
     *
     * <p>WHY : {@code outboxScheduler} n'a <b>qu'un</b> thread, parce que c'est ce qui fait que
     * l'ordre des sequences est l'ordre de publication. Y poser le balayage ferait attendre la
     * publication derriere une transaction qui verrouille jusqu'a cent lignes — et le balayage
     * ECRIT dans l'outbox, donc il retarderait l'envoi de ce qu'il vient d'ecrire.
     *
     * <p>Le nommer est obligatoire, et non un gout : order-service importe deja deux
     * {@code TaskScheduler} ({@code outboxScheduler}, {@code retryPauseScheduler}), donc Boot n'en
     * cree aucun par defaut et un {@code @Scheduled} sans {@code scheduler} choisirait au hasard.
     */
    @Bean
    ThreadPoolTaskScheduler sagaScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("saga-timeout-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        return scheduler;
    }

    /**
     * Le seul role de cette classe est de porter l'annotation d'ordonnancement, pour que
     * {@link SagaTimeoutService} reste testable sans Spring.
     */
    public static class SagaTimeoutTrigger {

        private static final Logger log = LoggerFactory.getLogger(SagaTimeoutTrigger.class);

        private final SagaTimeoutService service;

        SagaTimeoutTrigger(SagaTimeoutService service) {
            this.service = service;
        }

        /**
         * WHY un {@code initialDelay} configurable : un {@code fixedDelay} s'execute une premiere
         * fois <b>immediatement</b> au demarrage du contexte (CLAUDE.md §5). Un
         * {@code @SpringBootTest} qui monte le contexte complet annulerait donc, en un tour, les
         * commandes en attente de la base de DEVELOPPEMENT — et publierait leurs annulations dans
         * le vrai broker. Pousse a {@code 1h} dans ce test : la tache reste enregistree, donc
         * verifiable, mais ne part pas.
         *
         * <p>WHY {@code fixedDelay} et non {@code fixedRate} : deux balayages ne doivent jamais se
         * chevaucher. Avec {@code fixedRate}, un tour lent en declencherait un second qui ne
         * trouverait que des lignes verrouillees — du travail pour rien, et des connexions prises.
         */
        @Scheduled(
                fixedDelayString = "${eda.saga.sweep-interval:1m}",
                initialDelayString = "${eda.saga.initial-delay:30s}",
                scheduler = "sagaScheduler")
        public void sweep() {
            try {
                service.sweep();
            } catch (RuntimeException e) {
                // Un @Scheduled dont la methode leve n'est PAS reprogramme par Spring : le
                // balayage s'arreterait definitivement, et sans un mot de plus que cette
                // exception. Plus aucune commande n'expirerait, pour toujours.
                log.error("balayage des commandes expirees en echec, prochain tour dans un"
                        + " intervalle : {}", e.toString(), e);
            }
        }
    }
}
