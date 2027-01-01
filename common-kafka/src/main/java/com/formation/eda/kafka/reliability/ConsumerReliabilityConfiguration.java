package com.formation.eda.kafka.reliability;

import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.listener.CompositeRecordInterceptor;
import com.formation.eda.kafka.observability.CorrelationIdRecordInterceptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import com.formation.eda.kafka.observability.ProducerFactoryMetrics;
import com.formation.eda.kafka.observability.TemplateObservability;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerContainerPauseService;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.messaging.handler.invocation.MethodArgumentResolutionException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Clock;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * Mecanique de fiabilite consumer : classement des erreurs, retry, DLT, idempotence.
 *
 * <p><b>WHY importee explicitement et non auto-configuree.</b> Il n'y a volontairement pas de
 * {@code META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports}
 * dans ce module. Un service qui veut cette mecanique ecrit
 * {@code @Import(ConsumerReliabilityConfiguration.class)}. Quatre raisons :
 * <ul>
 *   <li>les 6 services dependent de {@code common-kafka} ; une auto-configuration sans
 *       condition s'appliquerait aussi aux consumers d'{@code order-service} et au binder
 *       Kafka Streams d'{@code analytics-service}, ce qui n'est pas voulu ;
 *   <li>le profil {@code cloud-stream} de {@code notification-service} doit rester <b>nu</b>
 *       pour servir de temoin (P1-T7) : il ne peut l'etre que si rien ne s'active tout seul ;
 *   <li>une ligne {@code @Import} se lit ; une auto-configuration est une magie a expliquer,
 *       et ce depot existe pour expliquer ;
 *   <li>en phase 6, les 5 services de la saga prendront chacun ce qu'ils veulent.
 * </ul>
 *
 * <p>Le service doit fournir un bean {@link ProcessedEventStore}. WHY ne pas le fournir ici
 * sous condition : {@code @ConditionalOnBean(JdbcClient.class)} dans une configuration
 * utilisateur est evalue AVANT les auto-configurations, donc la condition serait toujours
 * fausse et le bean jamais cree. Et sans condition, un service sans base ne pourrait plus
 * importer cette configuration. Le registre depend de la persistance du service : c'est au
 * service de le declarer.
 */
@Configuration(proxyBeanMethods = false)
// Cf. le commentaire jumeau dans OutboxConfiguration : notification-service n'importe QUE
// cette configuration, et son rejeu depuis la DLT a besoin de TracePropagation.
@org.springframework.context.annotation.Import(
        com.formation.eda.kafka.observability.ObservabilityConfiguration.class)
@EnableConfigurationProperties(ConsumerReliabilityProperties.class)
public class ConsumerReliabilityConfiguration {

    /**
     * Backoff des reessais <b>bloquants</b>, sur le topic principal.
     *
     * <p>Volontairement court. Ce retry occupe le thread du consumer : pendant qu'il attend,
     * les evenements suivants de la meme partition ne sont pas traites. Il est la pour
     * l'incident d'une demi-seconde — une reconnexion, un verrou momentane — pas pour attendre
     * un service en panne. Au-dela, c'est le role des topics de retry, qui liberent la
     * partition.
     *
     * <p>WHY {@link ExponentialBackOff} de spring-core et non
     * {@code org.springframework.kafka.support.ExponentialBackOffWithMaxRetries} : les deux
     * existent sur cette stack (verifie par {@code javap}), mais seul le premier a gagne
     * {@code setJitter}. Sans jitter, N instances du meme groupe reessaient a la meme
     * milliseconde et frappent ensemble la dependance qui vient de tomber.
     */
    public static ExponentialBackOff blockingBackOff(ConsumerReliabilityProperties props) {
        ExponentialBackOff backOff = new ExponentialBackOff();
        backOff.setInitialInterval(props.blockingInitialInterval().toMillis());
        backOff.setMultiplier(props.blockingMultiplier());
        // maxAttempts compte les REESSAIS : a 2, le listener est appele 3 fois en tout.
        backOff.setMaxAttempts(props.blockingRetries());
        backOff.setJitter(props.blockingJitter().toMillis());
        return backOff;
    }

    /**
     * Gestionnaire d'erreur du topic principal : quelques reessais bloquants, puis passage au
     * recoverer, qui publie vers l'etage de retry suivant (tache 5).
     *
     * <p>Expose en {@code static} pour etre testable sans contexte Spring : le classement des
     * exceptions est la decision la plus consequente de cette phase, elle merite des tests
     * directs.
     */
    public static DefaultErrorHandler blockingErrorHandler(ConsumerRecordRecoverer recoverer,
                                                           ConsumerReliabilityProperties props) {
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, blockingBackOff(props));

        // WHY: un message qui ne se decode pas ne se decodera pas mieux dans 400 ms. Le
        // reessayer coute le temps d'attente ET retarde le signalement du vrai probleme.
        //
        // Les quatre premieres sont DEJA non-retryables par defaut dans
        // ExceptionClassifier de spring-kafka (verifie par javap sur le jar : la carte
        // initiale contient DeserializationException, MessageConversionException,
        // MethodArgumentResolutionException, ConversionException, ClassCastException et
        // NoSuchMethodException). On les redeclare quand meme : ce depot existe pour que le
        // classement se LISE dans le code, et un defaut de framework qui change en silence a
        // la version suivante ne doit pas changer notre comportement.
        FATAL_EXCEPTIONS.forEach(handler::addNotRetryableExceptions);

        // WHY explicite alors que tout est retryable par defaut : l'intention doit se lire
        // dans le code. Un lecteur ne doit pas avoir a connaitre le defaut du framework pour
        // savoir ce qui est reessaye.
        handler.addRetryableExceptions(TransientProcessingException.class);

        // WHY: sans cela, l'offset d'un message publie en DLT n'est pas commite — il serait
        // repolle au prochain cycle, et republie en DLT indefiniment.
        handler.setCommitRecovered(true);

        return handler;
    }

    @Bean
    DefaultErrorHandler mainErrorHandler(ConsumerRecordRecoverer recoverer,
                                         ConsumerReliabilityProperties props) {
        return blockingErrorHandler(recoverer, props);
    }

    /**
     * Exceptions qui envoient un message directement en dead letter topic, sans passer par les
     * etages de retry.
     *
     * <p>Une seule liste, utilisee aux deux endroits qui doivent s'accorder : le classement du
     * gestionnaire d'erreur, et le resolveur de destination. Deux listes separees pourraient
     * divergér, et un message classe non-retryable mais route vers un etage de retry y
     * resterait a tourner jusqu'a la DLT — 35 secondes pour rien.
     */
    static final List<Class<? extends Exception>> FATAL_EXCEPTIONS = List.of(
            DeserializationException.class,
            MethodArgumentResolutionException.class,
            MessageConversionException.class,
            ConversionException.class,
            ClassCastException.class,
            NonRetryableEventException.class);

    /**
     * @return {@code true} si {@code exception}, ou n'importe laquelle de ses causes, est un
     *         echec definitif.
     *
     * <p>WHY parcourir les causes : le conteneur emballe l'exception du listener dans une
     * {@code ListenerExecutionFailedException}, et un echec de deserialisation arrive
     * lui-meme emballe. Tester le type de surface classerait tout comme retryable.
     */
    static boolean isFatal(Throwable exception) {
        for (Throwable current = exception; current != null; current = cause(current)) {
            for (Class<? extends Exception> fatal : FATAL_EXCEPTIONS) {
                if (fatal.isInstance(current)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Ou part un message qui vient d'echouer : l'etage de retry suivant, ou directement la DLT
     * si l'echec est definitif.
     *
     * <p>La partition est laissee a {@code -1} : le recoverer n'impose alors aucune partition et
     * le partitionneur la choisit depuis la cle. L'ordre par agregat est donc conserve a
     * l'interieur d'un etage. Imposer la partition d'origine casserait de toute facon la
     * publication sur un {@code .dlt} qui n'a qu'une partition.
     */
    static BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinationResolver(
            ConsumerReliabilityProperties props) {
        return (record, exception) -> {
            String topic = record.topic();
            // Rien ne consomme la DLT, mais un routage qui la renverrait vers un etage
            // creerait une boucle : .dlt -> .retry-1 -> .retry-2 -> .dlt -> ...
            if (isFatal(exception) || RetryTopology.stageOf(topic) < 0) {
                return new TopicPartition(RetryTopology.deadLetterOf(topic), -1);
            }
            return new TopicPartition(RetryTopology.next(topic, props.stageCount()), -1);
        };
    }

    private static Throwable cause(Throwable exception) {
        return exception.getCause() == exception ? null : exception.getCause();
    }

    /**
     * Horloge injectable : les tests du differe ont besoin d'une {@link Clock#fixed} pour
     * asserter une duree restante exacte plutot qu'un intervalle approximatif.
     */
    @Bean
    @ConditionalOnMissingBean(Clock.class)
    Clock systemClock() {
        return Clock.systemUTC();
    }

    @Bean
    DiagnosticHeaders diagnosticHeaders(Clock clock) {
        return new DiagnosticHeaders(clock);
    }

    /**
     * Template de publication des payloads <b>typés</b>, avec le serialiseur du service.
     *
     * <p>WHY declarer ce template alors que Boot en fournit un : le bean {@code kafkaTemplate}
     * de {@code KafkaAutoConfiguration} est {@code @ConditionalOnMissingBean(KafkaTemplate.class)}.
     * Des que ce module declare {@code byteArrayDltTemplate}, celui de Boot <b>n'est plus
     * cree</b>. Le recoverer recevait alors le meme template pour les deux types de payload et
     * echouait sur
     * {@code SerializationException: Can't convert value of class OrderPlaced to class
     * ByteArraySerializer} — bug trouve par {@code RetryChainTest}, invisible en test unitaire.
     */
    @Bean
    KafkaTemplate<String, Object> eventDltTemplate(ProducerFactory<?, ?> producerFactory,
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(typedProducer(producerFactory));
        // Un abandon en DLT est precisement ce qu'on veut retrouver dans une trace : le span de
        // publication porte alors le meme traceId que l'evenement d'origine, donc le chemin
        // complet — commande, autorisation, echec, etages de retry, abandon — se lit d'un bloc.
        TemplateObservability.enable(template, observationRegistries);
        // WHY allowNonTransactional, ajoute en P7-T1. Ce template est le SEUL a recevoir la
        // fabrique de Boot elle-meme ; les deux autres (byteArrayDltTemplate ici,
        // outboxKafkaTemplate dans OutboxConfiguration) en recopient les proprietes par
        // getConfigurationProperties(), qui ne contient PAS transactional.id — seul
        // copyWithConfigurationOverride le reporte (verifie par javap -c). Des qu'un service pose
        // spring.kafka.producer.transaction-id-prefix, ce template devient donc transactionnel
        // (KafkaTemplate lit producerFactory.transactionCapable() au constructeur) et toute
        // publication en DLT hors transaction leve « No transaction is in process ». La mecanique
        // de fiabilite de la phase 4 s'arreterait, et sur le chemin meme qui doit sauver les
        // messages.
        //
        // WHY cela plutot qu'une fabrique non transactionnelle a part, comme byteArrayDltTemplate :
        // allowNonTransactional ne fait que lever l'exigence d'une transaction, il n'empeche pas
        // d'en REJOINDRE une. Un envoi en DLT depuis un listener transactionnel rejoint donc la
        // transaction du conteneur — le record de DLT et le commit de l'offset deviennent
        // atomiques, ce qui est exactement ce que la phase 7 cherche. Une fabrique a part
        // l'interdirait, et un abandon republierait un doublon en DLT au reessai.
        template.setAllowNonTransactional(true);
        return template;
    }

    @SuppressWarnings("unchecked")
    private static ProducerFactory<String, Object> typedProducer(ProducerFactory<?, ?> producerFactory) {
        return (ProducerFactory<String, Object>) producerFactory;
    }

    /**
     * Template de publication des payloads <b>bruts</b>.
     *
     * <p>WHY un second template : un echec de deserialisation n'a pas d'objet a republier,
     * seulement les octets d'origine, que le recoverer recupere dans la
     * {@code DeserializationException}. Les passer au serialiseur JSON Schema echouerait une
     * seconde fois — et cette fois a l'interieur du mecanisme qui devait sauver le message.
     *
     * <p>La configuration est copiee de celle du producteur du service (meme broker, memes
     * reglages de fiabilite), en remplacant les seuls serialiseurs.
     */
    @Bean
    KafkaTemplate<String, byte[]> byteArrayDltTemplate(ProducerFactory<?, ?> producerFactory,
            ObjectProvider<io.micrometer.core.instrument.MeterRegistry> meterRegistries,
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries,
            @Value("${spring.application.name:eda}") String applicationName) {
        Map<String, Object> configs = new HashMap<>(producerFactory.getConfigurationProperties());
        configs.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class);
        configs.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                ByteArraySerializer.class);
        ProducerFactoryMetrics.nameClient(configs, applicationName + "-dlt-bytes");
        this.byteArrayProducerFactory = new DefaultKafkaProducerFactory<>(configs);
        // Meme raison que pour l'outbox : fabrique construite a la main, donc hors de portee du
        // customizer de Boot. Celle-ci ne publie que sur echec de DESERIALISATION, donc ses
        // metriques restent a zero en fonctionnement normal — et c'est la l'information utile.
        ProducerFactoryMetrics.instrument(this.byteArrayProducerFactory, meterRegistries);

        // WHY ce template doit suivre eventDltTemplate, ajoute en P7-T1 : le recoverer recoit une
        // MAP des deux, et spring-kafka exige qu'ils s'accordent — sinon le contexte ne demarre
        // plus du tout, sur « All templates must have the same setting for transactional ».
        // Constate : des que le service pose transaction-id-prefix, eventDltTemplate devient
        // transactionnel (il partage la fabrique de Boot) et celui-ci ne l'est pas, puisque
        // getConfigurationProperties() ne contient pas transactional.id.
        //
        // WHY un prefixe DISTINCT et non celui du service : le suffixe est un compteur PAR
        // fabrique (DefaultTransactionIdSuffixStrategy en declare un chacune). Deux fabriques du
        // meme prefixe mintent donc toutes deux le suffixe 0, donc le MEME transactional.id, et se
        // barrierent mutuellement — c'est la collision decrite dans l'application.yml du service,
        // mais a l'interieur d'une seule JVM.
        //
        // WHY AVANT de construire le template : KafkaTemplate lit transactionCapable() dans son
        // CONSTRUCTEUR et le fige (javap : getfield transactionIdPrefix, putfield transactional).
        // Poser le prefixe apres laisse donc un template non transactionnel sur une fabrique
        // transactionnelle — et l'erreur qu'on recoit est celle du recoverer, qui ne designe ni
        // ce bean ni l'ordre des deux lignes.
        String prefix = producerFactory.getTransactionIdPrefix();
        if (prefix != null) {
            this.byteArrayProducerFactory.setTransactionIdPrefix(prefix + "dlt-");
        }

        KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(this.byteArrayProducerFactory);
        if (prefix != null) {
            template.setAllowNonTransactional(true);
        }
        // Ce template ne publie que sur echec de DESERIALISATION, donc ses spans sont rares — et
        // c'est justement le cas ou l'on cherche : un payload illisible n'a plus de correlationId
        // exploitable, le traceparent du record etant alors la seule piste qui reste.
        TemplateObservability.enable(template, observationRegistries);
        return template;
    }

    /**
     * La fabrique du template {@code byte[]}, gardee pour pouvoir la FERMER.
     *
     * <p>WHY elle n'est pas un bean : {@link DefaultKafkaProducerFactory} <b>est</b> un
     * {@code ProducerFactory}, et le bean de Boot est
     * {@code @ConditionalOnMissingBean(ProducerFactory.class)}. En declarer un ici supprimerait
     * donc celui de Boot — exactement le piege deja rencontre avec {@code KafkaTemplate}, et
     * verifie : le contexte ne demarre plus, {@code byteArrayDltProducerFactory} ne trouvant
     * plus de {@code ProducerFactory} a copier.
     *
     * <p>WHY il faut quand meme la fermer : construite dans une methode, elle echappe au cycle
     * de vie du conteneur, et ses threads {@code producer-N} survivent a la fermeture du
     * contexte. Visible en test — le fork surefire ne sortait pas et devait etre tue
     * ({@code Surefire is going to kill self fork JVM. The exit has elapsed 30 seconds}).
     */
    private DefaultKafkaProducerFactory<String, byte[]> byteArrayProducerFactory;

    @jakarta.annotation.PreDestroy
    void closeByteArrayProducerFactory() {
        if (byteArrayProducerFactory != null) {
            byteArrayProducerFactory.destroy();
            byteArrayProducerFactory = null;
        }
    }

    /**
     * Publie un message en echec vers l'etage de retry suivant, ou vers la DLT.
     *
     * <p>Le template est choisi par <b>type de payload</b> : les octets bruts d'un echec de
     * deserialisation passent par le serialiseur ByteArray, tout le reste par le template du
     * service (JSON Schema, dont le sujet {@code ....dlt-OrderPlaced} est deja enregistre
     * depuis P2-T3).
     *
     * <p>{@code setAppendOriginalHeaders(false)} : sans cela, les headers
     * {@code kafka_dlt-original-*} s'empilent a chaque etage et un message en DLT en porte
     * trois jeux. Nos propres {@code x-origin-*}, eux, sont poses une seule fois par
     * {@link DiagnosticHeaders}.
     */
    @Bean
    DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            @Qualifier("eventDltTemplate") KafkaTemplate<String, Object> eventDltTemplate,
            @Qualifier("byteArrayDltTemplate") KafkaTemplate<String, byte[]> byteArrayDltTemplate,
            ConsumerReliabilityProperties props,
            DiagnosticHeaders diagnosticHeaders) {

        // LinkedHashMap : le recoverer parcourt les entrees dans l'ordre et prend la premiere
        // dont la classe accepte le payload. Object.class accepterait aussi un byte[].
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, byteArrayDltTemplate);
        templates.put(Object.class, eventDltTemplate);

        // WHY une sous-classe qui journalise : spring-kafka annonce ces decisions en DEBUG, et
        // personne ne tourne en DEBUG en production. Constate en P6-T3 sur l'infra reelle — un
        // evenement orphelin a traverse les deux etages puis la DLT en laissant « WARN : 0,
        // ERROR : 0 » dans la trace du service. La mecanique qui doit rendre les pannes visibles
        // etait elle-meme muette.
        DeadLetterPublishingRecoverer recoverer =
                new LoggingDeadLetterPublishingRecoverer(templates, destinationResolver(props));
        recoverer.setHeadersFunction(diagnosticHeaders);
        recoverer.setAppendOriginalHeaders(false);
        // WHY: sans cela, une publication en DLT qui echoue est journalisee et oubliee. Le
        // message disparait alors que tout le mecanisme existait pour le garder.
        recoverer.setFailIfSendResultIsError(true);
        return recoverer;
    }

    @Bean
    RetryStageSupport retryStageSupport(ConsumerReliabilityProperties props, Clock clock) {
        return new RetryStageSupport(props, clock);
    }

    /**
     * Garde-fou de demarrage : les etages configures et les {@code @KafkaListener} du contexte
     * doivent concorder.
     *
     * <p>WHY un bean et non un appel dans le constructeur de chaque classe de listeners : la
     * verite sur les etages ecoutes n'est pas dans une classe, elle est dans le registre des
     * conteneurs. Cf. {@link RetryStageWiringValidator} pour ce que la version precedente, une
     * constante par service, ne pouvait pas voir.
     *
     * <p>WHY un {@link ObjectProvider} : injecter le registre en ferait une <b>dependance</b> du
     * validateur, et {@code DefaultLifecycleProcessor} demarre les dependances d'un bean avant
     * lui, <b>quelle que soit leur phase</b>. Les conteneurs seraient donc deja abonnes quand la
     * verification tourne.
     */
    @Bean
    RetryStageWiringValidator retryStageWiringValidator(ObjectProvider<ListenerContainerRegistry> registry,
                                                        ConsumerReliabilityProperties props) {
        return new RetryStageWiringValidator(registry::getObject, props);
    }

    /**
     * Garde-fou de lecture transactionnelle (P7-T3).
     *
     * <p>Declare dans cette configuration, donc present dans les cinq services de la saga : un
     * record abandonne par le producteur transactionnel d'un service est ecrit dans un topic que
     * d'AUTRES services consomment, et seul leur {@code isolation.level} decide s'ils le voient.
     */
    @Bean
    ConsumerIsolationLevelValidator consumerIsolationLevelValidator(
            ObjectProvider<ConsumerFactory<?, ?>> consumerFactory) {
        return new ConsumerIsolationLevelValidator(consumerFactory::getObject);
    }

    /**
     * Ordonnanceur dedie a la reprise des partitions mises en pause.
     *
     * <p>WHY un bean a nous et non le {@code TaskScheduler} de Boot : Boot n'en configure un que
     * si l'application active l'ordonnancement ({@code @EnableScheduling}). Un service qui
     * importe cette configuration sans ordonnancement n'aurait aucun {@code TaskScheduler}, et
     * le contexte echouerait au demarrage sur une dependance manquante — pour un mecanisme qui
     * n'a besoin que de poser un reveil.
     *
     * <p>Un seul thread suffit : il ne fait qu'appeler {@code resume} a l'echeance.
     */
    @Bean
    ThreadPoolTaskScheduler retryPauseScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("retry-pause-");
        // L'etat de pause vit dans le conteneur, en memoire, et meurt avec le contexte : ce
        // reglage n'achete donc PAS la survie d'une pause au redemarrage. Il achete seulement
        // que l'arret attende les reprises deja programmees, au lieu de les abandonner.
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(5);
        return scheduler;
    }

    @Bean
    ListenerContainerPauseService listenerContainerPauseService(
            ListenerContainerRegistry registry,
            ThreadPoolTaskScheduler retryPauseScheduler) {
        return new ListenerContainerPauseService(registry, retryPauseScheduler);
    }

    /**
     * Gestionnaire d'erreur des conteneurs d'etage de retry.
     *
     * <p>Deux comportements dans un seul objet, distingues par le type d'exception :
     *
     * <ol>
     *   <li>{@link NotYetDueException} — le record est arrive trop tot. Le backoff vaut
     *       exactement la duree restante, et le {@link PartitionPausingBackOffHandler} met
     *       sa partition en pause au lieu de faire dormir le thread. L'offset n'est pas
     *       commite : le record est redelivre a la reprise, il est alors du, et il passe.
     *   <li><b>tout le reste</b> — un echec reel dans un etage de retry. Zero reessai
     *       bloquant : le record part immediatement vers l'etage suivant, ou vers la DLT.
     *       WHY zero : le delai de l'etage <i>est</i> l'attente. Y ajouter un backoff
     *       bloquant ferait attendre deux fois, dont une en occupant le thread.
     * </ol>
     *
     * <p>WHY {@code setBackOffFunction} et non un backoff fixe : la fonction recoit le record
     * <b>et l'exception</b>. C'est la seule facon d'attendre la duree restante propre a chaque
     * record — sans elle, il faudrait un pas fixe et re-verifier l'echeance a chaque reveil.
     */
    @Bean
    DefaultErrorHandler retryErrorHandler(ConsumerRecordRecoverer recoverer,
                                          ListenerContainerPauseService pauseService) {
        BackOff straightToNextStage = new FixedBackOff(0L, 0L);
        DefaultErrorHandler handler = new DefaultErrorHandler(
                recoverer, straightToNextStage, new PartitionPausingBackOffHandler(pauseService));

        handler.setBackOffFunction((record, exception) ->
                rootNotYetDue(exception) instanceof NotYetDueException notYetDue
                        // 3 tentatives et non 1 : une horloge qui derive de quelques
                        // millisecondes entre le producteur et le consumer ferait sinon partir
                        // en DLT un message dont le seul tort est d'etre arrive trop tot.
                        ? new FixedBackOff(notYetDue.remainingMillis(), 3L)
                        : straightToNextStage);

        // Retryable, impérativement : non-retryable, un record arrive trop tot partirait en DLT
        // au premier passage.
        handler.addRetryableExceptions(NotYetDueException.class);
        FATAL_EXCEPTIONS.forEach(handler::addNotRetryableExceptions);
        handler.setCommitRecovered(true);

        // Explicite plutot qu'herite du defaut : le compteur de tentatives d'un record est
        // remis a zero quand l'exception change. C'est ce qui empeche une attente d'echeance de
        // consommer les tentatives d'un echec reel survenu juste apres.
        handler.setResetStateOnExceptionChange(true);

        return handler;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> retryContainerFactory(
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries,
            CorrelationIdRecordInterceptor correlationIdRecordInterceptor,
            ConsumerFactory<?, ?> consumerFactory,
            @Qualifier("retryErrorHandler") DefaultErrorHandler retryErrorHandler,
            IdempotentRecordInterceptor idempotentRecordInterceptor,
            ObjectProvider<KafkaTransactionManager<?, ?>> kafkaTransactionManager,
            KafkaProperties kafkaProperties) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(typed(consumerFactory));
        factory.setCommonErrorHandler(retryErrorHandler);
        applyConcurrency(factory, kafkaProperties);
        factory.setRecordInterceptor(
                chain(correlationIdRecordInterceptor, idempotentRecordInterceptor));
        observeContainer(factory, observationRegistries);
        // Les etages de retry republient vers l'etage suivant ou la DLT : ils produisent, donc ils
        // ont la meme raison que le topic principal d'etre transactionnels.
        applyProducerTransaction(factory, kafkaTransactionManager);
        return factory;
    }

    /**
     * Fait executer le listener <b>dans</b> une transaction de producteur, quand le service en a un.
     *
     * <p>C'est ce reglage, et lui seul, qui met les <b>offsets</b> dans la transaction : le
     * conteneur appelle {@code sendOffsetsToTransaction()} a chaque acquittement, garde par un
     * {@code ifnull} sur son champ {@code producer} (verifie par {@code javap -c} sur
     * {@code KafkaMessageListenerContainer$ListenerConsumer}), et ce producteur vient du
     * gestionnaire Kafka-aware. « Consommer » et « produire » deviennent alors un seul acte : un
     * abandon laisse l'offset non commite, donc le record est redistribue, et le record republie
     * en DLT n'est jamais livre a un lecteur {@code read_committed}.
     *
     * <p><b>WHY {@code setKafkaAwareTransactionManager} et non {@code setTransactionManager}</b> :
     * les deux setters existent sur {@code ContainerProperties}, et le second accepte n'importe
     * quel {@code PlatformTransactionManager}. Y poser le gestionnaire JDBC compile, demarre, et
     * donne un tout AUTRE pattern — une transaction de base autour du listener, les offsets
     * commites normalement a cote, sans aucune atomicite entre les deux. Aucune erreur ne le
     * signale.
     *
     * <p><b>WHY conditionnel</b> : cette classe est importee par les CINQ services de la saga, et
     * un seul pose {@code transaction-id-prefix}. Ailleurs le bean n'existe meme pas (il est
     * {@code @ConditionalOnProperty}), et l'exiger empecherait ces services de demarrer.
     *
     * <p><b>Ce qui n'est PAS couvert, et ne peut pas l'etre.</b> L'ecriture en base du listener
     * reste dans sa propre transaction JDBC, imbriquee dans celle-ci : elle commite <b>avant</b> la
     * transaction Kafka. Entre les deux commits, une panne laisse la base ecrite et l'offset non
     * commite, donc le record est redistribue — c'est la table {@code processed_event}, et elle
     * seule, qui empeche l'effet de se reproduire. L'« exactly-once » de Kafka ne couvre que Kafka ;
     * la couture avec une autre ressource reste un « best effort 1PC », et c'est pourquoi l'outbox
     * ne disparait pas pour autant.
     */
    /**
     * Transmet {@code spring.kafka.listener.concurrency} a une fabrique construite a la main.
     *
     * <p>Sans cet appel la cle est <b>inerte</b> pour tous les listeners de ce depot. Boot la
     * lit bien — {@code ConcurrentKafkaListenerContainerFactoryConfigurer} enchaine
     * {@code KafkaProperties$Listener::getConcurrency} sur
     * {@code ConcurrentKafkaListenerContainerFactory::setConcurrency}, par references de methode
     * (visibles seulement avec {@code javap -v}, le constant pool : {@code javap -c} seul ne
     * montre pas un appel passe par {@code PropertyMapper}) — mais ce configurer n'est applique
     * qu'a <b>sa</b> fabrique, {@code kafkaListenerContainerFactory}. Les deux fabriques
     * ci-dessous sont construites par {@code new}, donc hors de sa portee, et le champ
     * {@code concurrency} de la fabrique est un {@code Integer} teste par {@code ifnull} : rester
     * a {@code null} ne produit aucune erreur, seulement un conteneur a un thread.
     *
     * <p>C'est la troisieme fois que ce depot paie le meme decoupage : les metriques de producteur
     * en P11-T1, l'extraction du contexte de trace en P11-T4, le parallelisme ici. Chaque fois le
     * reglage existe, Boot le lit, et il ne touche pas ce service.
     *
     * <p>On <b>leve</b> plutot que de retomber sur un defaut : un service qui oublie la cle aurait
     * exactement le comportement d'avant cette tache — un thread par {@code @KafkaListener}, quel
     * que soit le nombre de partitions — et rien ne le signalerait. Mesure P12-T1 :
     * {@code order-service} suivait 27 partitions avec tous ses identifiants de conteneur en
     * « -0 ».
     */
    private static void applyConcurrency(
            ConcurrentKafkaListenerContainerFactory<String, Object> factory,
            KafkaProperties kafkaProperties) {

        Integer concurrency = kafkaProperties.getListener().getConcurrency();
        if (concurrency == null) {
            throw new IllegalStateException(
                    "spring.kafka.listener.concurrency n'est pas pose : les conteneurs de ce "
                            + "service tourneraient a un seul thread par @KafkaListener, quel que "
                            + "soit le nombre de partitions, et rien ne le signalerait.");
        }
        factory.setConcurrency(concurrency);
    }

    private static void applyProducerTransaction(
            ConcurrentKafkaListenerContainerFactory<String, Object> factory,
            ObjectProvider<KafkaTransactionManager<?, ?>> kafkaTransactionManager) {

        KafkaTransactionManager<?, ?> manager = kafkaTransactionManager.getIfAvailable();
        if (manager != null) {
            factory.getContainerProperties().setKafkaAwareTransactionManager(manager);
        }
    }

    /**
     * Le conteneur enveloppe l'exception du listener dans une
     * {@code ListenerExecutionFailedException}. Sans ce deballage, le differe ne serait jamais
     * reconnu et chaque record non echu partirait a l'etage suivant immediatement.
     */
    static Throwable rootNotYetDue(Throwable exception) {
        Throwable current = exception;
        while (current != null && !(current instanceof NotYetDueException)) {
            current = current.getCause() == current ? null : current.getCause();
        }
        return current;
    }

    @Bean
    IdempotentRecordInterceptor idempotentRecordInterceptor(ProcessedEventStore store) {
        return new IdempotentRecordInterceptor(store);
    }

    /**
     * Fabrique de conteneurs du topic principal.
     *
     * <p>L'ordre compte : l'intercepteur d'idempotence tourne <b>avant</b> le listener, et le
     * gestionnaire d'erreur <b>apres</b> son echec.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> mainContainerFactory(
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries,
            CorrelationIdRecordInterceptor correlationIdRecordInterceptor,
            ConsumerFactory<?, ?> consumerFactory,
            DefaultErrorHandler mainErrorHandler,
            IdempotentRecordInterceptor idempotentRecordInterceptor,
            ObjectProvider<KafkaTransactionManager<?, ?>> kafkaTransactionManager,
            KafkaProperties kafkaProperties) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(typed(consumerFactory));
        factory.setCommonErrorHandler(mainErrorHandler);
        applyConcurrency(factory, kafkaProperties);
        factory.setRecordInterceptor(
                chain(correlationIdRecordInterceptor, idempotentRecordInterceptor));
        observeContainer(factory, observationRegistries);
        // P7-T2 : le listener tourne dans une transaction de producteur, donc son offset est
        // commite PAR cette transaction (cf. applyProducerTransaction).
        applyProducerTransaction(factory, kafkaTransactionManager);
        return factory;
    }

    /**
     * Le bean de Boot est un {@code DefaultKafkaConsumerFactory<?, ?>} : ses types sont decides
     * par la configuration ({@code key-deserializer} / {@code value-deserializer}), pas par le
     * code. La conversion est donc sans risque reel ici, et la faire une seule fois dans une
     * methode nommee vaut mieux que de la repandre.
     */
    /**
     * Compose les intercepteurs de record, <b>dans cet ordre</b> (P11-T5).
     *
     * <p>{@code setRecordInterceptor} n'en accepte qu'un ; {@code CompositeRecordInterceptor} les
     * enchaine. L'ORDRE n'est pas cosmetique, et il se deduit du bytecode du composite :
     * {@code intercept} <b>s'arrete au premier qui rend {@code null}</b>. La deduplication rend
     * {@code null} sur un doublon, donc la placer en premier priverait la ligne « doublon saute »
     * du {@code correlationId} — exactement la ligne qu'on cherche quand on se demande pourquoi
     * un evenement n'a rien produit.
     *
     * <p>Dans l'autre sens il n'y a pas de symetrie a payer : {@code afterRecord} est appele sur
     * <b>tous</b> les delegues, y compris quand le record a ete saute, donc le MDC est nettoye
     * meme sur le chemin du doublon. Verifie au bytecode du conteneur : la branche « record
     * saute » acquitte, puis appelle {@code success()} et {@code afterRecord()}.
     */
    @SafeVarargs
    private static RecordInterceptor<String, Object> chain(
            RecordInterceptor<String, Object>... interceptors) {
        return new CompositeRecordInterceptor<>(interceptors);
    }

    /**
     * Rend le conteneur observable (P11-T4).
     *
     * <p><b>C'est la moitie qui manque le plus facilement.</b> La propriete
     * {@code spring.kafka.listener.observation-enabled} est lue par Boot et appliquee a SA
     * fabrique de conteneurs ; les deux fabriques ci-dessus sont construites a la main, et tous
     * les {@code @KafkaListener} de ce depot passent par elles. Sans cet appel, la propriete est
     * posee dans les six {@code application.yml}, le contexte demarre, les tests passent — et
     * chaque service <b>demarre sa propre trace</b> a la consommation, parce que le
     * {@code traceparent} du record n'est jamais extrait.
     *
     * <p>Le symptome est le plus trompeur du tracing : il n'y a pas d'erreur, il y a des traces,
     * elles sont completes <i>pour un service</i>. Mesure avant correction : cinq services, zero
     * trace a plus d'un service. Ce qui le trahit dans le journal est une colonne de MDC vide sur
     * les threads {@code ...Container#N-0-C-1}, alors que le thread {@code outbox-N} du meme
     * service en porte une.
     */
    private static void observeContainer(ConcurrentKafkaListenerContainerFactory<String, Object> factory,
            ObjectProvider<io.micrometer.observation.ObservationRegistry> observationRegistries) {
        com.formation.eda.kafka.observability.TemplateObservability.enable(
                factory.getContainerProperties(), observationRegistries);
    }

    @SuppressWarnings("unchecked")
    static ConsumerFactory<String, Object> typed(ConsumerFactory<?, ?> consumerFactory) {
        return (ConsumerFactory<String, Object>) consumerFactory;
    }

}
