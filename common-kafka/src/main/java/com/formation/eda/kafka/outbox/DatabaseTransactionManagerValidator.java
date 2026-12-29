package com.formation.eda.kafka.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.function.Supplier;

/**
 * Verifie qu'un {@code @Transactional} non qualifie ouvre bien une transaction de BASE.
 *
 * <p><b>Le defaut qu'il attrape est muet, et il detruit l'outbox.</b> Poser
 * {@code spring.kafka.producer.transaction-id-prefix} fait apparaitre un
 * {@link KafkaTransactionManager}. Or l'auto-configuration de Boot pour le gestionnaire JDBC est
 * {@code @ConditionalOnMissingBean(TransactionManager.class)} : elle se desactive donc, et le
 * contexte se retrouve avec <b>un seul</b> gestionnaire, celui de Kafka. Tout
 * {@code @Transactional} non qualifie — et ils le sont tous ici — s'y rattache alors : chaque
 * instruction SQL part en <b>auto-commit</b>, pendant qu'une transaction de producteur Kafka est
 * ouverte autour.
 *
 * <p>Consequence exacte : le mouvement de stock et la ligne d'outbox ne sont plus ecrits ensemble.
 * Un echec entre les deux laisse le stock deduit sans evenement, ou l'inverse. Les verrous
 * {@code for update} sont relaches a chaque instruction. Et <b>rien n'est journalise</b> : les
 * ecritures reussissent, le service repond, les tests unitaires qui appellent les services sans
 * proxy Spring passent. Constate en P7-T1 sur {@code inventory-service}, dont le javadoc de
 * {@code PersistenceConfiguration} affirmait — et affirme de nouveau — que les quatre tables sont
 * ecrites dans une seule transaction.
 *
 * <p>Remede chez l'appelant : declarer explicitement le gestionnaire JDBC en {@code @Primary}.
 * Ce garde-fou existe parce que le defaut se represente <b>a chaque service</b> qui deviendra
 * transactionnel, sans qu'une seule ligne de son code ne change.
 *
 * <p><b>WHY des {@link Supplier} et non une injection directe</b> : un {@code SmartLifecycle} dont
 * le constructeur recoit ses cibles en fait des <b>dependances</b>, et
 * {@code DefaultLifecycleProcessor.doStart} demarre les dependances d'un bean avant lui, quelle que
 * soit leur phase. La verification arriverait apres ce qu'elle doit preceder.
 */
public class DatabaseTransactionManagerValidator implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DatabaseTransactionManagerValidator.class);

    private final Supplier<DataSource> dataSource;
    private final Supplier<PlatformTransactionManager> defaultTransactionManager;

    private volatile boolean running;

    /**
     * @param dataSource                rend {@code null} si le service n'a pas de base
     * @param defaultTransactionManager rend le gestionnaire que Spring choisirait pour un
     *                                  {@code @Transactional} non qualifie, ou {@code null} s'il y
     *                                  en a plusieurs sans {@code @Primary}
     */
    public DatabaseTransactionManagerValidator(Supplier<DataSource> dataSource,
                                              Supplier<PlatformTransactionManager> defaultTransactionManager) {
        this.dataSource = dataSource;
        this.defaultTransactionManager = defaultTransactionManager;
    }

    @Override
    public void start() {
        validate();
        this.running = true;
    }

    /** Visible pour les tests. */
    public void validate() {
        if (dataSource.get() == null) {
            // Service sans base : aucun @Transactional a proteger.
            return;
        }

        PlatformTransactionManager resolved = defaultTransactionManager.get();

        if (resolved == null) {
            throw new IllegalStateException("""
                    Plusieurs PlatformTransactionManager et aucun @Primary : tout @Transactional non \
                    qualifie echouera a l'EXECUTION sur NoUniqueBeanDefinitionException, donc au \
                    premier evenement consomme et non au demarrage. Declarer le gestionnaire JDBC \
                    en @Primary, ou qualifier chaque @Transactional.""");
        }

        if (resolved instanceof KafkaTransactionManager) {
            throw new IllegalStateException("""
                    Le gestionnaire de transaction par defaut est celui de KAFKA, pas celui de la \
                    base. Tout @Transactional non qualifie ouvrirait une transaction de producteur \
                    Kafka pendant que chaque instruction SQL partirait en auto-commit : le \
                    mouvement de stock et sa ligne d'outbox ne seraient plus ecrits ensemble, et \
                    rien ne le signalerait. Cause : l'auto-configuration JDBC de Boot est \
                    @ConditionalOnMissingBean(TransactionManager.class), donc poser \
                    spring.kafka.producer.transaction-id-prefix la desactive. Remede : declarer \
                    @Primary JdbcTransactionManager transactionManager(DataSource) dans le \
                    service.""");
        }

        log.info("gestionnaire de transaction par defaut : {}", resolved.getClass().getSimpleName());
    }

    @Override
    public void stop() {
        this.running = false;
    }

    @Override
    public boolean isRunning() {
        return this.running;
    }

    @Override
    public int getPhase() {
        // Avant que les conteneurs de listeners ne demarrent (phase Integer.MAX_VALUE - 100), donc
        // avant qu'un seul record ne soit consomme, mais apres l'instanciation des singletons.
        return 0;
    }
}
