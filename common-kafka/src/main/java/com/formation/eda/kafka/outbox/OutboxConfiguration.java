package com.formation.eda.kafka.outbox;

import com.formation.eda.kafka.observability.ObservabilityConfiguration;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.events.EventTypeRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import com.formation.eda.kafka.observability.ProducerFactoryMetrics;
import com.formation.eda.kafka.observability.TemplateObservability;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import tools.jackson.databind.ObjectMapper;

import jakarta.annotation.PreDestroy;
import java.util.HashMap;
import java.util.Map;

import javax.sql.DataSource;

/**
 * L'outbox transactionnel, pour les services qui ecrivent un etat en base.
 *
 * <p>WHY une configuration importee et non un scan de composants : ces classes vivent dans
 * {@code common-kafka}, donc hors du scan des services. Le deplacement de
 * {@code KafkaEventPublisher} l'a demontre a nos frais — un {@code @Component} y est invisible
 * et le contexte echoue au demarrage. C'est la meme decision que pour la mecanique de
 * fiabilite de la phase 4.
 *
 * <p>Le service doit fournir une {@link JdbcClient} — donc avoir une base — et poser
 * {@code @EnableScheduling} s'il veut que le publisher tourne. Activer l'ordonnancement est une
 * decision du service, pas de cette bibliotheque.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxProperties.class)
// ObservabilityConfiguration porte TracePropagation, partagee avec le rejeu depuis la DLT :
// Spring dedoublonne les @Import, donc l'importer ici ET dans ConsumerReliabilityConfiguration
// donne le bean une seule fois, quel que soit le sous-ensemble qu'un service importe.
@Import({PublicationConfiguration.class, ObservabilityConfiguration.class})
public class OutboxConfiguration {

    @Bean
    OutboxRepository outboxRepository(JdbcClient jdbcClient) {
        return new JdbcOutboxRepository(jdbcClient);
    }

    @Bean
    OutboxWriter outboxWriter(OutboxRepository outboxRepository, ObjectMapper objectMapper,
            TracePropagation tracePropagation) {
        return new OutboxWriter(outboxRepository, objectMapper, tracePropagation);
    }

    @Bean
    @ConditionalOnMissingBean(EventTypeRegistry.class)
    EventTypeRegistry eventTypeRegistry() {
        return EventTypeRegistry.standard();
    }

    @Bean
    OutboxRowPublisher outboxRowPublisher(OutboxRepository outboxRepository,
                                          EventPublisher eventPublisher,
                                          EventTypeRegistry eventTypeRegistry,
                                          ObjectMapper objectMapper,
                                          TracePropagation tracePropagation) {
        return new TransactionalOutboxRowPublisher(
                outboxRepository, eventPublisher, eventTypeRegistry, objectMapper,
                tracePropagation);
    }

    /**
     * WHY un bean a part et non un champ d'{@code OutboxPublisher} : {@code recordFailure} est
     * {@code @Transactional(REQUIRES_NEW)}. Appelee par auto-invocation, elle contournerait le
     * proxy et ecrirait dans la transaction annulee — donc nulle part. Le passage par un bean
     * rend l'appel inter-proxy obligatoire, comme pour {@link OutboxRowPublisher}.
     */
    @Bean
    OutboxQuarantine outboxQuarantine(OutboxRepository outboxRepository, OutboxProperties properties) {
        return new OutboxQuarantine(outboxRepository, properties);
    }

    /**
     * La reprise d'une ligne condamnee, et son endpoint.
     *
     * <p>WHY les deux ici plutot que dans chaque service : les quatre services a outbox ont
     * exactement le meme besoin, et recopier un controleur quatre fois est la facon connue de
     * n'en corriger que trois. Le bean n'existe donc que la ou {@code OutboxConfiguration} est
     * importee — order, payment, inventory, shipping —, et pas chez les deux services qui n'ont
     * pas d'outbox a eux.
     */
    @Bean
    OutboxRequeueService outboxRequeueService(OutboxRepository outboxRepository) {
        return new OutboxRequeueService(outboxRepository);
    }

    /**
     * L'endpoint n'existe QUE si on le demande, et le defaut est de ne pas l'avoir.
     *
     * <p>WHY ce drapeau : ces deux routes republient des evenements metier sans la moindre
     * authentification, et {@code /admin/dlt} — le precedent du depot — n'est garde par rien du
     * tout. Suivre ce precedent reviendrait a ajouter une seconde surface ouverte en comptant sur
     * le bind loopback de CLAUDE.md §1 comme unique protection. Or ce bind n'isole deja pas des
     * CONTENEURS sur Docker Desktop (mesure en P11-T2 : un conteneur voisin joint un service lie
     * a {@code 127.0.0.1}), donc « non publie » ne veut pas dire « injoignable ».
     *
     * <p>Le service, lui, reste toujours disponible : c'est la route HTTP qui est optionnelle,
     * pas la capacite de reprendre une ligne. {@code matchIfMissing} est laisse a son defaut
     * ({@code false}) — une cle absente vaut desactive.
     *
     * <p>Pour l'activer : {@code eda.outbox.admin.enabled: true}. L'authentification reste a
     * faire, pour cette route comme pour {@code /admin/dlt} : c'est le sujet de P12-T8.
     */
    @Bean
    @ConditionalOnProperty("eda.outbox.admin.enabled")
    OutboxAdminController outboxAdminController(OutboxRequeueService outboxRequeueService) {
        return new OutboxAdminController(outboxRequeueService);
    }

    @Bean
    OutboxPublisher outboxPublisher(OutboxRepository outboxRepository,
                                    OutboxRowPublisher outboxRowPublisher,
                                    OutboxQuarantine outboxQuarantine,
                                    OutboxProperties properties) {
        return new OutboxPublisher(outboxRepository, outboxRowPublisher, outboxQuarantine,
                properties.batchSize());
    }

    /**
     * Purges et metriques.
     *
     * <p>{@code Clock.systemUTC()} et non un {@code Clock} injecte : aucun autre bean de ce
     * module n'en declare un, et en declarer un ici le rendrait visible — donc injectable — par
     * tout le service, pour le seul besoin d'un test. {@code OutboxMaintenanceIT} construit la
     * classe a la main avec une horloge fixe.
     */
    @Bean
    OutboxMaintenance outboxMaintenance(OutboxRepository outboxRepository,
                                        OutboxProperties properties,
                                        io.micrometer.core.instrument.MeterRegistry meterRegistry) {
        OutboxMaintenance maintenance =
                new OutboxMaintenance(outboxRepository, properties, java.time.Clock.systemUTC());
        maintenance.registerMetrics(meterRegistry);
        return maintenance;
    }

    /**
     * Declenche la purge, une fois par heure.
     *
     * <p>WHY sur le MEME {@code outboxScheduler} que le polling, a un seul thread : une purge
     * et une publication ne doivent pas se marcher dessus sur les memes lignes. C'est
     * precisement pourquoi la purge est bornee a
     * {@value OutboxMaintenance#PURGE_BATCH} lignes — sur ce thread, une purge longue retarde
     * la publication d'autant.
     *
     * <p>WHY {@code initialDelay} : au demarrage, le thread doit servir le polling, pas un
     * balayage de la table.
     */
    @Bean
    OutboxPurgeTrigger outboxPurgeTrigger(OutboxMaintenance outboxMaintenance) {
        return new OutboxPurgeTrigger(outboxMaintenance);
    }

    /**
     * Declenche la boucle de publication.
     *
     * <p>WHY {@code scheduler = "outboxScheduler"} au lieu de laisser Boot choisir : le
     * {@code taskScheduler} de Boot n'est cree que s'il n'existe AUCUN autre bean
     * {@code TaskScheduler}. Or {@code ConsumerReliabilityConfiguration} de la phase 4 declare
     * deja {@code retryPauseScheduler}. Aujourd'hui aucun service n'importe les deux, donc ca
     * marcherait par chance — mais des la phase 6, un service qui importe la fiabilite ET
     * l'outbox ferait tourner le polling sur le thread de reprise des partitions, ou un envoi
     * bloque retarderait les {@code resume}. La garantie d'ordre ne doit pas dependre d'un
     * defaut.
     *
     * <p>WHY cette methode est ici et non sur {@code OutboxPublisher} : l'ordonnancement est une
     * decision de cablage, pas une propriete du publisher. {@code OutboxPublisherTest} appelle
     * donc {@code publishPending()} directement, sans contexte Spring.
     */
    @Bean
    OutboxPollingTrigger outboxPollingTrigger(OutboxPublisher outboxPublisher) {
        return new OutboxPollingTrigger(outboxPublisher);
    }

    /** Un seul thread : l'ordre des sequences est donc l'ordre de publication. */
    @Bean
    ThreadPoolTaskScheduler outboxScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("outbox-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        return scheduler;
    }

    /**
     * Le producteur du publisher, aux horloges COURTES.
     *
     * <p>WHY un producteur a part : la transaction de publication reste ouverte pendant l'envoi.
     * Avec les horloges d'{@code order-service} ({@code delivery.timeout.ms: 120000},
     * {@code max.block.ms} au defaut de 60 s), une seule ligne en echec tiendrait une connexion
     * Hikari et un verrou de ligne pendant DEUX MINUTES, toutes les 500 ms. Ici, un echec coute
     * au pire quelques secondes et laisse la ligne pour le tour suivant.
     *
     * <p>WHY la fabrique n'est pas un bean : {@link DefaultKafkaProducerFactory} EST un
     * {@code ProducerFactory}, et le bean de Boot est
     * {@code @ConditionalOnMissingBean(ProducerFactory.class)}. En declarer un ici supprimerait
     * celui de Boot — piege rencontre en phase 4 avec {@code KafkaTemplate}. Elle est donc
     * gardee en champ et fermee par {@link #closeOutboxProducerFactory()} : construite dans une
     * methode, elle echapperait sinon au cycle de vie du conteneur et ses threads
     * {@code producer-N} survivraient a la fermeture du contexte.
     */
    @Bean
    KafkaTemplate<String, Object> outboxKafkaTemplate(ProducerFactory<?, ?> producerFactory,
            ObjectProvider<io.micrometer.core.instrument.MeterRegistry> meterRegistries,
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries,
            @Value("${spring.application.name:eda}") String applicationName) {
        Map<String, Object> configs = new HashMap<>(producerFactory.getConfigurationProperties());
        // Temps d'attente quand le buffer est plein ou que les metadonnees manquent. Defaut 60 s.
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2_000);
        // Budget d'UNE tentative reseau. Defaut 30 s.
        configs.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000);
        // Budget TOTAL, reessais compris. Defaut 120 s. C'est lui qui bornait la transaction.
        configs.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000);
        // WHY nommer le client AVANT de construire la fabrique : sans client.id explicite, Kafka
        // numerote producer-1, producer-2... dans l'ordre de creation, donc selon le trafic.
        ProducerFactoryMetrics.nameClient(configs, applicationName + "-outbox");
        this.outboxProducerFactory = new DefaultKafkaProducerFactory<>(configs);
        // WHY ici et pas par Boot : KafkaAutoConfiguration n'applique son
        // DefaultKafkaProducerFactoryCustomizer qu'a SA fabrique. Mesure avant correction :
        // zero famille kafka_producer_* exposee apres cinq publications reelles.
        ProducerFactoryMetrics.instrument(this.outboxProducerFactory, meterRegistries);
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(typed(this.outboxProducerFactory));
        // WHY ici aussi, et c'est le cablage le PLUS important des trois (P11-T4) : chaque
        // evenement metier de ce depot passe par l'outbox. Sans observation sur ce template, le
        // seul chemin de publication du domaine serait le seul a ne poser aucun traceparent, et
        // la saga n'aurait aucune trace alors que les six services seraient instrumentes.
        // `spring.kafka.template.observation-enabled` ne vaut que pour le template de Boot.
        TemplateObservability.enable(template, observationRegistries);
        return template;
    }

    private DefaultKafkaProducerFactory<?, ?> outboxProducerFactory;

    @PreDestroy
    void closeOutboxProducerFactory() {
        if (outboxProducerFactory != null) {
            outboxProducerFactory.destroy();
            outboxProducerFactory = null;
        }
    }

    @SuppressWarnings("unchecked")
    private static ProducerFactory<String, Object> typed(ProducerFactory<?, ?> factory) {
        return (ProducerFactory<String, Object>) factory;
    }

    /**
     * Le seul role de cette classe est de porter l'annotation d'ordonnancement.
     *
     * <p>Elle garde {@code OutboxPublisher} testable sans Spring, et rend visible en un endroit
     * la frequence du polling et le thread sur lequel il tourne.
     */
    public static class OutboxPollingTrigger {

        private final OutboxPublisher publisher;

        OutboxPollingTrigger(OutboxPublisher publisher) {
            this.publisher = publisher;
        }

        /**
         * WHY un {@code initialDelay} configurable, alors que zero est le bon defaut en
         * production : un {@code fixedDelay} s'execute une premiere fois <b>immediatement</b>
         * au demarrage du contexte. Un test qui monte le contexte complet publiait donc, en un
         * tour, les lignes en attente de la base de DEVELOPPEMENT vers le vrai broker —
         * constate le 2026-12-19 : {@code ./mvnw test} a publie une ligne qu'aucun test n'avait
         * ecrite. Un test qui verifie le cablage de l'ordonnanceur met cette propriete a {@code 1h}
         * : la tache reste enregistree, donc verifiable, mais ne part pas.
         */
        @Scheduled(
                fixedDelayString = "${eda.outbox.poll-interval:500ms}",
                initialDelayString = "${eda.outbox.initial-delay:0s}",
                scheduler = "outboxScheduler")
        public void poll() {
            publisher.publishPending();
        }
    }

    /** Idem pour la purge : l'annotation vit au cablage, la logique dans la classe metier. */
    public static class OutboxPurgeTrigger {

        private final OutboxMaintenance maintenance;

        OutboxPurgeTrigger(OutboxMaintenance maintenance) {
            this.maintenance = maintenance;
        }

        @Scheduled(
                fixedDelayString = "PT1H",
                initialDelayString = "PT1M",
                scheduler = "outboxScheduler")
        public void purge() {
            maintenance.purgePublished();
        }
    }

    /**
     * Le garde-fou de P7-T1 : un {@code @Transactional} non qualifie doit ouvrir une transaction de
     * BASE, pas de producteur Kafka.
     *
     * <p>Declare ici parce que c'est l'outbox que le defaut detruit : sans transaction de base, le
     * changement d'etat et sa ligne d'outbox ne sont plus ecrits ensemble, et le pattern ne garantit
     * plus rien — sans un mot dans les traces.
     *
     * <p>WHY des {@link ObjectProvider} convertis en {@code Supplier} : la resolution se fait dans
     * {@code start()}, donc le garde-fou ne depend d'aucun des deux beans, et ne force pas leur
     * demarrage avant le sien (cf. le javadoc du validateur).
     */
    @Bean
    DatabaseTransactionManagerValidator databaseTransactionManagerValidator(
            ObjectProvider<DataSource> dataSource,
            ObjectProvider<PlatformTransactionManager> transactionManagers) {
        return new DatabaseTransactionManagerValidator(
                dataSource::getIfAvailable, transactionManagers::getIfUnique);
    }
}
