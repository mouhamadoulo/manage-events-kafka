package com.formation.eda.kafka.health;

import com.formation.eda.kafka.outbox.OutboxRepository;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ListenerContainerRegistry;

/**
 * Les trois indicateurs de sante propres a ce depot (P11-T6).
 *
 * <p>Importee explicitement par les <b>six</b> applications — y compris {@code analytics-service},
 * qui n'importe aucune autre configuration de {@code common-kafka} : un service sans broker
 * joignable est en panne, qu'il consomme par {@code @KafkaListener} ou par Kafka Streams.
 *
 * <h2>Ce que chaque indicateur rend, et pourquoi ce n'est pas la meme chose</h2>
 *
 * <ul>
 *   <li>{@code kafkaBroker} — {@code DOWN} si le broker ne repond pas. Dans le groupe
 *       {@code readiness}, jamais {@code liveness} : un redemarrage ne ressuscite pas un broker.
 *   <li>{@code consumerLag} — {@code DEGRADED} au-dela du seuil, {@code UNKNOWN} si la mesure
 *       a echoue ou s'il n'y a aucun conteneur a mesurer.
 *   <li>{@code outbox} — {@code DEGRADED} si la file ne s'ecoule plus, {@code DOWN} si la base
 *       est inaccessible. Present seulement dans les services qui ont une outbox.
 * </ul>
 *
 * <h2>Conditionnalite</h2>
 *
 * <p>{@code OutboxRepository} n'existe que dans les quatre services qui importent
 * {@code OutboxConfiguration} ; {@code notification-service} et {@code analytics-service}
 * n'auront donc pas ce contributeur. L'exiger les empecherait de demarrer — meme raisonnement
 * que pour le gestionnaire de transaction Kafka, absent des services non transactionnels.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(HealthProperties.class)
public class KafkaHealthConfiguration {

    /**
     * L'{@code Admin} des sondes, distinct de celui que spring-kafka cree pour les topics.
     *
     * <p>WHY un client a part : les horloges. Celui de Boot porte les delais par defaut
     * ({@code default.api.timeout.ms} a 60 s), ce qui est raisonnable pour creer un topic au
     * demarrage et absurde pour une sonde de sante. Le probleme est le meme que pour les deux
     * {@code KafkaTemplate} de l'outbox et de la DLT : un seul client pour deux usages aux
     * exigences de temps opposees donne forcement tort a l'un des deux.
     *
     * <p>WHY {@code destroyMethod} : un {@code AdminClient} tient un thread et des connexions.
     */
    @Bean(destroyMethod = "close")
    Admin healthAdmin(KafkaAdmin kafkaAdmin, HealthProperties properties) {
        Map<String, Object> configuration = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        long millis = properties.brokerTimeout().toMillis();
        configuration.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) millis);
        configuration.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) millis);
        // Sans cela, un broker injoignable fait attendre la resolution DNS et les reconnexions
        // bien au-dela du delai de la sonde.
        configuration.put(AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, millis);
        // WHY le defaut n'est pas "health" : la concatenation donnerait "health-health", et cet
        // identifiant se lit dans le journal du client Kafka comme dans ses metriques. Mesure en
        // P11-T7 : `[AdminClient clientId=health-health]`. Quand KafkaAdmin n'en porte pas, le nom
        // de l'application est le seul reperage utile.
        Object clientIdExistant = configuration.get(AdminClientConfig.CLIENT_ID_CONFIG);
        configuration.put(AdminClientConfig.CLIENT_ID_CONFIG,
                clientIdExistant == null ? "health" : clientIdExistant + "-health");
        return Admin.create(configuration);
    }

    @Bean
    HealthIndicator kafkaBrokerHealthIndicator(Admin healthAdmin, HealthProperties properties) {
        return new CachedHealthIndicator(
                new KafkaBrokerHealthIndicator(healthAdmin, properties.brokerTimeout()),
                properties.cacheTtl());
    }

    /**
     * WHY un {@code ObjectProvider} pour le registre, et non une injection directe : un bean qui
     * recoit {@code ListenerContainerRegistry} au constructeur en fait une <b>dependance</b>, et
     * {@code DefaultLifecycleProcessor.doStart} demarre les dependances d'un bean avant lui,
     * quelle que soit leur phase (P7-T2). Ici l'indicateur n'est pas un {@code SmartLifecycle},
     * donc l'ordre importe peu — mais la forme reste celle du depot, et elle rend l'indicateur
     * constructible dans un test sans registre.
     */
    @Bean
    HealthIndicator consumerLagHealthIndicator(Admin healthAdmin,
            ObjectProvider<ListenerContainerRegistry> registry, HealthProperties properties) {
        return new CachedHealthIndicator(
                new ConsumerLagHealthIndicator(healthAdmin, registry::getObject,
                        properties.brokerTimeout(), properties.maxLag()),
                properties.cacheTtl());
    }

    @Bean
    HealthIndicator outboxHealthIndicator(ObjectProvider<OutboxRepository> outbox,
            HealthProperties properties) {
        OutboxRepository depot = outbox.getIfAvailable();
        if (depot == null) {
            // WHY un indicateur « non applicable » plutot que pas de bean : le nom du
            // contributeur est celui du bean, donc son ABSENCE serait un trou silencieux dans
            // /actuator/health — et un groupe de sonde qui le nommerait empecherait le service
            // de demarrer (HealthContributorMembershipValidator). Un UNKNOWN qui dit pourquoi
            // se lit ; une clef manquante ne se lit pas.
            return () -> org.springframework.boot.health.contributor.Health.unknown()
                    .withDetail("reason", "ce service n'a pas d'outbox")
                    .build();
        }
        // Pas de cache : les trois chiffres viennent de la base locale, sans aller-retour
        // reseau, et ils changent a chaque tour de publication — les mettre en cache ferait
        // mentir la sonde pendant une rafale, pour rien.
        return new OutboxHealthIndicator(depot, properties.maxPending(), properties.maxOldestAge());
    }
}
