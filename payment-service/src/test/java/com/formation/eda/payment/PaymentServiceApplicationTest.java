package com.formation.eda.payment;

import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.IdempotentRecordInterceptor;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.payment.application.AuthorizePaymentService;
import com.formation.eda.payment.application.RefundPaymentService;
import com.formation.eda.payment.domain.PaymentLedger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifie que le contexte demarre, <b>et</b> que ce dont la participation a la saga depend est
 * bien la.
 *
 * <p>Ni broker ni base requis : les conteneurs de listeners ne demarrent pas
 * ({@code auto-startup=false}), le producteur Kafka se connecte paresseusement, Hikari n'ouvre une
 * connexion qu'a la premiere requete, et Flyway est desactive — c'est le seul composant qui
 * exigerait une base <b>au demarrage</b>.
 *
 * <p>Les trois assertions de cablage de cette classe portent sur des pannes <b>muettes</b> :
 * chacune laisse le service demarrer normalement et ne se voit qu'en production, tard.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        // Un fixedDelay part IMMEDIATEMENT au demarrage du contexte (CLAUDE.md §5) : sans cette
        // ligne, ce test publierait vers le vrai broker les lignes en attente de la base de
        // developpement. La tache reste enregistree, donc l'assertion tient ; seule son execution
        // est repoussee au-dela de la vie du contexte.
        "eda.outbox.initial-delay=1h"})
class PaymentServiceApplicationTest {

    @Autowired
    private AuthorizePaymentService authorizePaymentService;

    @Autowired
    private PaymentLedger paymentLedger;

    @Autowired
    private RefundPaymentService refundPaymentService;

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private IdempotentRecordInterceptor idempotentRecordInterceptor;

    @Autowired
    private ProcessedEventStore processedEventStore;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private Map<String, DataSource> dataSources;

    // WHY ApplicationContext et non Map<String, ScheduledTaskHolder> : une Map injectee est une
    // dependance REQUISE. Sans @EnableScheduling, aucun bean de ce type n'existe, le contexte
    // refuse de demarrer, et TOUS les tests de cette classe tombent sur la meme erreur — le
    // diagnostic disparait sous le bruit.
    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le contexte demarre avec le metier, l'outbox et l'idempotence cables")
    void contextLoadsWithTheSagaParticipationWiredIn() {
        assertThat(authorizePaymentService).isNotNull();
        assertThat(paymentLedger).isNotNull();
        // Viennent de common-kafka par @Import, pas d'un scan : un @Component y serait invisible
        // depuis com.formation.eda.payment.
        assertThat(outboxWriter).isNotNull();
        assertThat(idempotentRecordInterceptor).isNotNull();
        assertThat(processedEventStore).isNotNull();
    }

    @Test
    @DisplayName("les trois listeners du topic de commande sont enregistres")
    void theThreeOrderListenersAreRegistered() {
        // WHY les trois : un etage de retry sans listener est un topic ou les echecs s'accumulent
        // sans que personne ne les relise. Le service demarre, publie en .retry-1, et le message
        // y reste pour toujours.
        Set<String> topics = listenerRegistry.getListenerContainers().stream()
                .flatMap(container -> java.util.Arrays.stream(
                        container.getContainerProperties().getTopics()))
                .collect(Collectors.toSet());

        assertThat(topics).containsExactlyInAnyOrder(
                "shop.order.events.v1",
                "shop.order.events.v1.retry-1",
                "shop.order.events.v1.retry-2");
    }

    @Test
    @DisplayName("les deux templates Kafka coexistent, chacun avec ses horloges")
    void bothKafkaTemplatesCoexist() {
        // payment-service est le PREMIER service a importer a la fois l'outbox (phase 5) et la
        // mecanique de fiabilite (phase 4). Chacune declare un KafkaTemplate<String, Object>, et
        // leur rencontre a casse le demarrage : « expected single matching bean but found 2:
        // eventDltTemplate, outboxKafkaTemplate ». Le reglage est un @Qualifier dans
        // PublicationConfiguration, et ce test garde l'intention : les deux doivent EXISTER, et
        // rester distincts. Les fondre en un seul ferait publier l'outbox avec les horloges
        // longues de la DLT (delivery.timeout.ms 120 s contre 5 s), et une ligne en echec
        // tiendrait une connexion Hikari et un verrou de ligne pendant deux minutes.
        Map<String, KafkaTemplate> templates = context.getBeansOfType(KafkaTemplate.class);

        assertThat(templates).containsKeys(
                "outboxKafkaTemplate", "eventDltTemplate", "byteArrayDltTemplate");
        assertThat(templates.get("outboxKafkaTemplate"))
                .isNotSameAs(templates.get("eventDltTemplate"));
    }

    @Test
    @DisplayName("une seule DataSource : les trois tables partagent la transaction")
    void asingleDataSourceMeansASingleTransaction() {
        // L'hypothese dont depend l'atomicite de ce service : la marque d'idempotence, la
        // decision de paiement et la ligne d'outbox sont ecrites par le MEME JdbcClient, sur la
        // MEME connexion, dans la MEME transaction. Deux DataSource les separeraient en silence.
        assertThat(dataSources).hasSize(1);
        // Pas de JPA ici, contrairement a order-service : une seule table, aucune relation, et
        // l'outbox travaille deja par JdbcClient. JdbcTransactionManager suffit donc — ce qui
        // n'etait PAS le cas d'order-service, dont l'entite est geree par Hibernate.
        assertThat(transactionManager.getClass().getName())
                .isEqualTo("org.springframework.jdbc.support.JdbcTransactionManager");
    }

    @Test
    @DisplayName("l'auto-configuration Flyway de Boot est au classpath")
    void bootFlywayAutoConfigurationIsOnTheClasspath() {
        // PIEGE Spring Boot 4 : « org.flywaydb:flyway-core » apporte la bibliotheque, PAS
        // l'auto-configuration. Avec flyway-core seul, le contexte demarre sans un mot, aucune
        // migration n'est appliquee, et chaque evenement part en DLT sur BadSqlGrammarException.
        assertThat(ClassUtils.isPresent(
                "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration",
                getClass().getClassLoader()))
                .as("spring-boot-starter-flyway doit etre declare, pas seulement flyway-core")
                .isTrue();
    }

    @Test
    @DisplayName("le polling de l'outbox est reellement ordonnance")
    void theOutboxPollingIsActuallyScheduled() {
        // PIEGE qui a coute quatre taches a order-service : un @Scheduled est INERTE sans
        // @EnableScheduling, et sans le moindre avertissement. Le service demarrerait, la
        // decision de paiement serait ecrite, la ligne d'outbox aussi — et aucun PaymentAuthorized
        // n'atteindrait jamais le topic. La saga s'arreterait la, en silence.
        Map<String, ScheduledTaskHolder> holders = context.getBeansOfType(ScheduledTaskHolder.class);

        assertThat(holders)
                .as("@EnableScheduling manquant : aucun ScheduledTaskHolder dans le contexte, "
                        + "donc aucun @Scheduled n'est execute")
                .isNotEmpty();

        Set<String> scheduled = holders.values().stream()
                .flatMap(holder -> holder.getScheduledTasks().stream())
                .map(ScheduledTask::toString)
                .collect(Collectors.toSet());

        assertThat(scheduled)
                .as("les taches de l'outbox doivent etre enregistrees : %s", scheduled)
                .anyMatch(task -> task.contains("OutboxPollingTrigger.poll"))
                .anyMatch(task -> task.contains("OutboxPurgeTrigger.purge"));
    }

    @Test
    @DisplayName("le deserialiseur configure aiguille sur l'en-tete eventType")
    void theConfiguredDeserializerRoutesOnTheEventType() {
        // REGRESSION REELLE, reparee en P6-T6 : ce service lit shop.order.events.v1, qui porte
        // trois types depuis que P6-T5 y publie OrderCompleted. Avec json.value.type, les deux
        // autres arrivaient au constructeur compact d'OrderPlaced, levaient, et un evenement
        // parfaitement valide partait en DLT EN SE FAISANT PASSER POUR UNE PANNE — constate le
        // 2026-12-19 a 19:06:02 sur shop.order.events.v1.dlt. La configuration est la seule chose
        // qui l'empeche, et une configuration ne se compile pas : d'ou ce test.
        String delegate = context.getEnvironment().getProperty(
                "spring.kafka.consumer.properties.spring.deserializer.value.delegate.class");

        assertThat(delegate)
                .isEqualTo("com.formation.eda.kafka.json.EventTypeRoutingDeserializer");
        assertThat(ClassUtils.isPresent(delegate, getClass().getClassLoader())).isTrue();
        // Et aucun type epingle : la propriete et l'aiguillage s'excluent, et la laisser donnerait
        // l'illusion d'un filet.
        assertThat(context.getEnvironment()
                .getProperty("spring.kafka.consumer.properties.json.value.type")).isNull();
    }

    @Test
    @DisplayName("la compensation est cablee")
    void theCompensationIsWiredIn() {
        assertThat(refundPaymentService).isNotNull();
    }

    @Test
    @DisplayName("ce service n'etant pas transactionnel, ses conteneurs ne le sont pas non plus")
    void theListenerContainersStayNonTransactional() {
        // P7-T2, cote NEGATIF. Le cablage transactionnel vit dans common-kafka, donc dans une
        // classe que les CINQ services importent, alors qu'un seul pose transaction-id-prefix. Si
        // le gestionnaire etait pose inconditionnellement, ce service-ci n'aurait meme pas le bean
        // a injecter ; et s'il l'avait, chaque listener ouvrirait une transaction de producteur
        // sans qu'aucune production ne la justifie. Ce test fige la condition.
        assertThat(context.getBeansOfType(KafkaTransactionManager.class))
                .as("aucun transaction-id-prefix dans ce service, donc aucun gestionnaire Kafka")
                .isEmpty();

        assertThat(context.getBeansOfType(ConcurrentKafkaListenerContainerFactory.class).values())
                .isNotEmpty()
                .allSatisfy(factory -> assertThat(
                        factory.getContainerProperties().getKafkaAwareTransactionManager())
                        .isNull());
    }
}
