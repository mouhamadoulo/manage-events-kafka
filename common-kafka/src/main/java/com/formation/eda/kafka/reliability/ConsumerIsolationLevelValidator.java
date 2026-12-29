package com.formation.eda.kafka.reliability;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.ConsumerFactory;

import java.util.Locale;
import java.util.function.Supplier;

/**
 * Verifie au DEMARRAGE que le consumer lit en {@code read_committed}.
 *
 * <p><b>WHY ce garde-fou existe.</b> L'atomicite d'une transaction Kafka est une propriete de
 * <b>lecture</b>, et d'elle seule. Un record abandonne n'est pas efface du log : il y est ecrit, et
 * un marqueur d'abandon le cache — mais ne le cache qu'aux lecteurs qui acceptent de le voir. Le
 * defaut de Kafka est {@code read_uncommitted} (defaut de Spring Boot aussi :
 * {@code spring.kafka.consumer.isolation-level=read-uncommitted}), donc un consumer qu'on laisse
 * tranquille livre les records abandonnes a l'application comme les autres. Tout le travail de
 * P7-T1 et P7-T2 — producteur transactionnel, offsets commites dans la transaction — ne produit
 * alors <b>aucune</b> garantie observable. Et l'echec est parfaitement muet : rien ne distingue un
 * record abandonne d'un record normal une fois qu'il est passe au listener.
 *
 * <p><b>WHY sur les CINQ services, et pas seulement sur celui qui produit.</b> {@code
 * inventory-service} publie transactionnellement vers les etages de retry et la DLT des topics
 * qu'il consomme, c'est-a-dire {@code shop.order.events.v1.retry-N} et
 * {@code shop.payment.events.v1.retry-N}. Or ces topics ne sont pas a lui : {@code
 * shop.order.events.v1.retry-1} est consomme par <b>quatre</b> services (inventory, notification,
 * payment, shipping), chacun dans son groupe. Une republication abandonnee par inventory serait
 * donc livree aux trois autres. Le raisonnement « ce service ne produit rien de transactionnel,
 * donc il n'a pas besoin de read_committed » est faux des qu'un <b>voisin</b> devient
 * transactionnel — et il le devient sans qu'une ligne du service lecteur ne change. C'est le meme
 * piege qu'« ajouter un type a un topic ne touche a aucune ligne de ses consumers ».
 *
 * <p><b>WHY lire la configuration de la fabrique et non la propriete.</b> Verifier que
 * {@code application.yml} contient la ligne ne prouverait que l'existence de la ligne. Ce qui
 * compte est ce que le consumer recevra, apres liaison relachee de Boot, apres surcharge par
 * {@code spring.kafka.consumer.properties.*}, et apres toute fabrique redefinie par un service. La
 * fabrique est la source de verite ; la propriete n'en est qu'une des causes.
 *
 * <p><b>WHY un {@link Supplier} et non la fabrique injectee</b> : voir
 * {@link RetryStageWiringValidator} — {@code DefaultLifecycleProcessor.doStart} demarre d'abord les
 * dependances declarees du bean, quelle que soit leur phase, donc une injection au constructeur
 * ferait demarrer ce qu'on veut verifier avant de l'avoir verifie.
 *
 * <p><b>Ce que ce garde-fou ne dit pas.</b> Il ne dit rien du <b>cout</b> : en
 * {@code read_committed}, un consumer ne lit pas au-dela du dernier offset stable (LSO), donc une
 * transaction ouverte sur une partition retarde la livraison de tout ce qui la suit. C'est l'objet
 * de la mesure de P7-T5.
 */
public class ConsumerIsolationLevelValidator implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ConsumerIsolationLevelValidator.class);

    static final String REQUIRED = "read_committed";

    private final Supplier<ConsumerFactory<?, ?>> consumerFactory;

    private volatile boolean running;

    public ConsumerIsolationLevelValidator(Supplier<ConsumerFactory<?, ?>> consumerFactory) {
        this.consumerFactory = consumerFactory;
    }

    @Override
    public void start() {
        validate();
        this.running = true;
    }

    void validate() {
        Object configured =
                consumerFactory.get().getConfigurationProperties()
                        .get(ConsumerConfig.ISOLATION_LEVEL_CONFIG);
        String normalized = configured == null
                ? null
                : configured.toString().trim().toLowerCase(Locale.ROOT).replace('-', '_');

        if (!REQUIRED.equals(normalized)) {
            throw new IllegalStateException(
                    """
                    isolation.level vaut %s, et doit valoir %s.

                    Un record abandonne n'est pas efface du log : il y est ecrit, et un marqueur \
                    d'abandon ne le cache qu'aux lecteurs read_committed. En %s, ce service livre \
                    donc a ses listeners des records dont la transaction a ete annulee, sans qu'\
                    aucune trace ne les distingue d'un record normal. L'atomicite des transactions \
                    est une propriete de LECTURE : un seul consumer laisse au defaut suffit a la \
                    faire tomber pour tout le chemin qu'il sert.

                    Remede : spring.kafka.consumer.isolation-level: read_committed dans \
                    l'application.yml du service.\
                    """
                            .formatted(
                                    configured == null ? "le defaut (read_uncommitted)" : "'" + configured + "'",
                                    REQUIRED,
                                    normalized == null ? "read_uncommitted" : normalized));
        }

        log.info("isolation.level : {} — les records abandonnes ne seront pas livres", REQUIRED);
    }

    @Override
    public void stop() {
        this.running = false;
    }

    @Override
    public boolean isRunning() {
        return this.running;
    }

    /**
     * Phase 0 : avant le demarrage des conteneurs de listeners (phase {@code 2147483547}), donc
     * avant qu'un seul record ne soit lu.
     */
    @Override
    public int getPhase() {
        return 0;
    }
}
