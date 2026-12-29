package com.formation.eda.inventory;

import com.formation.eda.events.Topics;
import com.formation.eda.inventory.application.ReserveStockService;
import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.IdempotentRecordInterceptor;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import com.formation.eda.inventory.api.LabEosBenchmarkController;
import com.formation.eda.inventory.api.LabStockStateController;
import com.formation.eda.inventory.api.LabTransactionController;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifie que le contexte demarre, <b>et</b> que ce dont la reservation depend est bien la.
 *
 * <p>Ni broker ni base requis : les conteneurs de listeners ne demarrent pas, le producteur Kafka
 * se connecte paresseusement, Hikari n'ouvre une connexion qu'a la premiere requete, et Flyway est
 * desactive — c'est le seul composant qui exigerait une base <b>au demarrage</b>.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        // Un fixedDelay part IMMEDIATEMENT au demarrage du contexte (CLAUDE.md §5) : sans cette
        // ligne, ce test publierait vers le vrai broker les lignes en attente de la base de
        // developpement.
        "eda.outbox.initial-delay=1h"})
class InventoryServiceApplicationTest {

    @Autowired
    private ReserveStockService reserveStockService;

    @Autowired
    private InventoryLedger inventoryLedger;

    @Autowired
    private OrderLinesProjection orderLinesProjection;

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private IdempotentRecordInterceptor idempotentRecordInterceptor;

    @Autowired
    private ProcessedEventStore processedEventStore;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private ProducerFactory<?, ?> producerFactory;

    @Autowired
    @Qualifier("mainContainerFactory")
    private ConcurrentKafkaListenerContainerFactory<String, Object> mainContainerFactory;

    @Autowired
    @Qualifier("retryContainerFactory")
    private ConcurrentKafkaListenerContainerFactory<String, Object> retryContainerFactory;

    @Autowired
    @Qualifier("eventDltTemplate")
    private KafkaTemplate<String, Object> eventDltTemplate;

    @Autowired
    @Qualifier("byteArrayDltTemplate")
    private KafkaTemplate<String, byte[]> byteArrayDltTemplate;

    @Autowired
    @Qualifier("outboxKafkaTemplate")
    private KafkaTemplate<String, Object> outboxKafkaTemplate;

    @Autowired
    private Map<String, DataSource> dataSources;

    // WHY ApplicationContext et non Map<String, ScheduledTaskHolder> : une Map injectee est une
    // dependance REQUISE. Sans @EnableScheduling, aucun bean de ce type n'existe, le contexte
    // refuse de demarrer, et TOUS les tests tombent sur la meme erreur.
    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le contexte demarre avec le stock, la projection et l'outbox cables")
    void contextLoadsWithTheReservationWiredIn() {
        assertThat(reserveStockService).isNotNull();
        assertThat(inventoryLedger).isNotNull();
        assertThat(orderLinesProjection).isNotNull();
        assertThat(outboxWriter).isNotNull();
        assertThat(idempotentRecordInterceptor).isNotNull();
        assertThat(processedEventStore).isNotNull();
        assertThat(dataSources).hasSize(1);
    }

    @Test
    @DisplayName("les six listeners sont enregistres : deux topics, trois etages chacun")
    void theSixListenersAreRegistered() {
        // WHY verifier les six : ce service est le premier a consommer DEUX topics metier, et un
        // etage de retry sans listener est un topic ou les echecs s'accumulent sans que personne ne
        // les relise. C'est par ces etages que passe le desordre entre topics — sans eux, un
        // PaymentAuthorized arrive avant son OrderPlaced finirait en DLT au premier essai.
        Set<String> topics = listenerRegistry.getListenerContainers().stream()
                .flatMap(container -> Arrays.stream(container.getContainerProperties().getTopics()))
                .collect(Collectors.toSet());

        assertThat(topics).containsExactlyInAnyOrder(
                Topics.ORDER_EVENTS,
                Topics.ORDER_EVENTS_RETRY_1,
                Topics.ORDER_EVENTS_RETRY_2,
                Topics.PAYMENT_EVENTS,
                Topics.PAYMENT_EVENTS_RETRY_1,
                Topics.PAYMENT_EVENTS_RETRY_2);
    }

    @Test
    @DisplayName("le deserialiseur configure est celui qui aiguille sur le type")
    void theConfiguredDeserializerRoutesOnTheEventType() {
        // WHY ce test : ce service lit un topic qui porte DEUX types. Avec json.value.type, le
        // mauvais type arriverait au constructeur compact du record et partirait en DLT en se
        // faisant passer pour une panne. La configuration est la seule chose qui l'empeche, et une
        // configuration ne se compile pas.
        String delegate = context.getEnvironment().getProperty(
                "spring.kafka.consumer.properties.spring.deserializer.value.delegate.class");

        assertThat(delegate)
                .as("le delegue doit etre EventTypeRoutingDeserializer, pas celui de Confluent")
                .isEqualTo("com.formation.eda.kafka.json.EventTypeRoutingDeserializer");
        assertThat(ClassUtils.isPresent(delegate, getClass().getClassLoader())).isTrue();
    }

    @Test
    @DisplayName("l'auto-configuration Flyway de Boot est au classpath")
    void bootFlywayAutoConfigurationIsOnTheClasspath() {
        // PIEGE Spring Boot 4 : flyway-core apporte la bibliotheque, PAS l'auto-configuration.
        // Avec flyway-core seul, le contexte demarre sans un mot et aucune migration n'est
        // appliquee — ici, le stock n'existerait meme pas.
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
        // @EnableScheduling. Ici, le stock serait deduit en base et aucun StockReserved
        // n'atteindrait le topic : de la marchandise immobilisee que plus aucune commande n'attend.
        Map<String, ScheduledTaskHolder> holders = context.getBeansOfType(ScheduledTaskHolder.class);

        assertThat(holders)
                .as("@EnableScheduling manquant : aucun ScheduledTaskHolder dans le contexte")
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

    // --- P7-T1 : le producteur transactionnel ------------------------------------------------

    @Test
    @DisplayName("le producteur est transactionnel, et le prefixe est celui qu'on a configure")
    void theProducerIsTransactionalWithTheConfiguredPrefix() {
        // WHY un test de CONFIGURATION : une propriete ne se compile pas. La retirer ne casse
        // aucune compilation et ne leve rien au demarrage — le producteur redeviendrait
        // simplement non transactionnel, et tout ce que la phase 7 construit par-dessus
        // s'appliquerait a du vide.
        assertThat(producerFactory.transactionCapable()).isTrue();
        assertThat(context.getEnvironment()
                .getProperty("spring.kafka.producer.transaction-id-prefix"))
                .isEqualTo("inventory-tx-");
    }

    @Test
    @DisplayName("le KafkaTransactionManager de Boot existe et porte la fabrique du service")
    void bootAutoConfiguresTheTransactionManagerOnTheServiceFactory() {
        // Boot le declare sous @ConditionalOnProperty("spring.kafka.producer.transaction-id-prefix")
        // (javap -v sur KafkaAutoConfiguration) : aucun bean a ecrire, mais rien non plus qui
        // previendrait de sa disparition si la propriete partait.
        Map<String, KafkaTransactionManager> managers =
                context.getBeansOfType(KafkaTransactionManager.class);

        assertThat(managers).hasSize(1);
        assertThat(managers.values().iterator().next().getProducerFactory())
                .as("le gestionnaire doit porter LA fabrique du service, sinon il ouvrirait "
                        + "des transactions sur un autre producteur que celui qui publie")
                .isSameAs(producerFactory);
    }

    @Test
    @DisplayName("le template de DLT est transactionnel mais tolere l'envoi hors transaction")
    void theDeadLetterTemplateToleratesNonTransactionalSends() {
        // LE piege de P7-T1. eventDltTemplate est le seul template a recevoir la fabrique de Boot
        // elle-meme : il devient donc transactionnel avec elle, et sans allowNonTransactional
        // toute publication en DLT hors transaction leverait « No transaction is in process ».
        // La mecanique censee sauver les messages s'arreterait, et seulement a l'execution.
        assertThat(eventDltTemplate.isTransactional())
                .as("il partage la fabrique du service, donc il suit sa capacite transactionnelle")
                .isTrue();
        assertThat(eventDltTemplate.isAllowNonTransactional())
                .as("sans cela, la DLT ne fonctionne plus des qu'un service devient transactionnel")
                .isTrue();
    }

    @Test
    @DisplayName("les deux templates de DLT s'accordent sur transactional, avec des prefixes distincts")
    void bothDeadLetterTemplatesAgreeOnTransactionalWithDistinctPrefixes() {
        // DeadLetterPublishingRecoverer recoit une MAP des deux templates (l'un pour un payload
        // type, l'autre pour les octets bruts d'un echec de deserialisation) et spring-kafka exige
        // qu'ils s'accordent : sinon le contexte ne demarre PAS, sur « All templates must have the
        // same setting for transactional ». Trouve en lancant ce test, pas en relisant le code.
        assertThat(byteArrayDltTemplate.isTransactional()).isTrue();
        assertThat(byteArrayDltTemplate.isAllowNonTransactional()).isTrue();

        // Et les prefixes doivent DIFFERER : le suffixe est un compteur par fabrique, donc deux
        // fabriques du meme prefixe mintent le meme transactional.id et se barrierent.
        assertThat(byteArrayDltTemplate.getProducerFactory().getTransactionIdPrefix())
                .isEqualTo("inventory-tx-dlt-")
                .isNotEqualTo(producerFactory.getTransactionIdPrefix());
    }

    @Test
    @DisplayName("l'outillage de l'experience P7-T4 est ABSENT hors profil lab")
    void theTransactionLabIsAbsentWithoutTheLabProfile() {
        // WHY ce test : /lab/transactions/{commit,abort,hang} ecrit dans un topic Kafka sans la
        // moindre authentification — l'infra locale est en PLAINTEXT (CLAUDE.md §1) — et /hang
        // laisse DELIBEREMENT une transaction ouverte, ce qui fige le dernier offset stable de sa
        // partition. Un @Profile oublie ne casse rien et ne se voit nulle part : l'endpoint repond,
        // simplement. C'est exactement le genre de porte qu'il faut fermer par un test.
        assertThat(context.getBeansOfType(LabTransactionController.class)).isEmpty();
    }

    @Test
    @DisplayName("le banc de mesure P7-T5 est ABSENT hors profil lab")
    void theEosBenchmarkIsAbsentWithoutTheLabProfile() {
        // Meme raison que ci-dessus, en pire sur un point : /lab/eos/sweep ecrit par defaut
        // 20 000 records par essai et par scenario, soit des centaines de milliers de records par
        // appel. Un @Profile oublie laisserait un service deploye exposer, sans authentification,
        // de quoi saturer un broker depuis une seule requete HTTP.
        assertThat(context.getBeansOfType(LabEosBenchmarkController.class)).isEmpty();
    }

    @Test
    @DisplayName("l'amorcage du topic d'etat est ABSENT hors profil lab")
    void theStockStateSnapshotIsAbsentWithoutTheLabProfile() {
        // P9-T10. Meme raison que les deux precedents : POST /lab/inventory/state/snapshot ecrit
        // autant de records dans un topic METIER qu'il y a d'articles au catalogue, sans
        // authentification. Un @Profile oublie laisserait n'importe quel appelant republier tout
        // l'etat du stock a volonte — et sur un topic compacte, le dernier record ecrit est celui
        // qui survit.
        assertThat(context.getBeansOfType(LabStockStateController.class)).isEmpty();
    }

    @Test
    @DisplayName("les conteneurs executent le listener DANS une transaction de producteur")
    void theListenerContainersRunInsideAProducerTransaction() {
        // P7-T2. C'est ce reglage, et lui seul, qui met les OFFSETS dans la transaction : le
        // conteneur appelle sendOffsetsToTransaction() quand son champ producer est non nul
        // (javap -c sur KafkaMessageListenerContainer$ListenerConsumer : chaque appel est garde par
        // un ifnull sur ce champ), et ce producteur vient du gestionnaire Kafka-aware.
        //
        // WHY setKafkaAwareTransactionManager et non setTransactionManager : les deux setters
        // existent sur ContainerProperties, et le second accepte n'importe quel
        // PlatformTransactionManager. Y poser le gestionnaire JDBC compile, demarre, et donne un
        // tout AUTRE pattern — une transaction de base autour du listener, offsets commites
        // normalement a cote. La confusion ne produit aucune erreur.
        KafkaTransactionManager<?, ?> expected =
                context.getBean(KafkaTransactionManager.class);

        assertThat(mainContainerFactory.getContainerProperties().getKafkaAwareTransactionManager())
                .as("le topic principal doit produire sa DLT et commiter son offset ensemble")
                .isSameAs(expected);
        assertThat(retryContainerFactory.getContainerProperties().getKafkaAwareTransactionManager())
                .as("les etages de retry republient, donc ils produisent aussi")
                .isSameAs(expected);
    }

    @Test
    @DisplayName("un @Transactional non qualifie ouvre une transaction de BASE, pas de Kafka")
    void theDefaultTransactionManagerIsTheDatabaseOne() {
        // LE defaut le plus grave de P7-T1, et le plus muet. DataSourceTransactionManagerAutoConfiguration
        // est @ConditionalOnMissingBean(TransactionManager.class) : l'apparition du
        // KafkaTransactionManager l'a DESACTIVEE, et le contexte n'a plus contenu qu'un seul
        // gestionnaire, celui de Kafka. Tous les @Transactional de ce depot sont non qualifies —
        // chaque instruction SQL serait partie en auto-commit a l'interieur d'une transaction de
        // producteur, donc le mouvement de stock et sa ligne d'outbox n'auraient plus ete ecrits
        // ensemble. Aucune erreur, aucun log, et les tests unitaires des services ne le voient pas
        // puisqu'ils appellent les methodes sans proxy Spring.
        assertThat(context.getBean(PlatformTransactionManager.class))
                .as("c'est le gestionnaire que Spring choisit pour un @Transactional sans qualifieur")
                .isInstanceOf(JdbcTransactionManager.class);
    }

    @Test
    @DisplayName("le gestionnaire Kafka reste present a cote, pour le conteneur de P7-T2")
    void theKafkaTransactionManagerIsStillAvailableAlongside() {
        // Le remede ne doit pas supprimer ce qu'il protege : declarer le gestionnaire JDBC en
        // @Primary ne doit pas faire disparaitre celui de Kafka, qui sera pose sur le conteneur de
        // listeners en P7-T2.
        assertThat(context.getBeansOfType(KafkaTransactionManager.class)).hasSize(1);
        assertThat(context.getBeansOfType(PlatformTransactionManager.class))
                .as("les deux coexistent, l'un @Primary et l'autre nomme")
                .hasSize(2);
    }

    @Test
    @DisplayName("l'outbox garde un producteur NON transactionnel")
    void theOutboxProducerStaysNonTransactional() {
        // Sa fabrique est construite a partir de getConfigurationProperties(), qui ne contient pas
        // transactional.id : le constructeur de DefaultKafkaProducerFactory lit cette cle, appelle
        // setTransactionIdPrefix et la RETIRE de la map (javap -c). Seul
        // copyWithConfigurationOverride la reporte.
        //
        // Et c'est voulu : l'outbox ouvre UNE transaction de base par ligne. Une transaction Kafka
        // englobante regrouperait des lignes independantes et perdrait la propriete « une ligne
        // publiee est une ligne marquee », qui est tout l'interet du pattern.
        assertThat(outboxKafkaTemplate.isTransactional())
                .as("une transaction Kafka par-dessus l'outbox regrouperait des lignes independantes")
                .isFalse();
    }
}
