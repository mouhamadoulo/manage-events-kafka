package com.formation.eda.kafka.reliability;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Verifie au DEMARRAGE que chaque topic metier consomme a bien un listener pour <b>chacun</b> de
 * ses etages de retry, ni plus ni moins que ce que {@code eda.reliability.stage-delays} declare.
 *
 * <p>WHY cette verification existe. Les delais sont reglables — un reglage qu'on ne peut pas
 * changer est un reglage qu'on ne peut pas mesurer — mais les topics et les listeners, eux, sont
 * figes. Les deux desaccords possibles sont silencieux a l'execution :
 * <ul>
 *   <li><b>un etage declare sans listener</b> : un echec dans {@code .retry-2} est route vers
 *       {@code .retry-3}, qui n'existe pas ({@code auto.create.topics.enable=false}). La
 *       publication echoue, le recoverer est configure pour remonter l'erreur, et le record est
 *       rejoue en boucle sur {@code .retry-2}. C'est une <b>partition bloquee</b>, c'est-a-dire
 *       exactement ce que la phase 4 a supprime ;
 *   <li><b>un listener sans delai declare</b> : {@link ConsumerReliabilityProperties#delayOfStage}
 *       leve, chaque record de cet etage part en DLT en se faisant passer pour une panne.
 * </ul>
 *
 * <p><b>WHY lire le registre des conteneurs et non un nombre ecrit a la main.</b> Jusqu'a P6-T8,
 * chacun des cinq services portait une constante {@code LISTENED_STAGES = 2} et un commentaire
 * « doit rester egal au nombre de methodes de retry ». C'etait un invariant que <b>personne ne
 * verifiait</b> : supprimer une methode {@code @KafkaListener} laissait la constante a 2, la
 * verification passait, et l'etage orphelin bloquait sa partition — le defaut meme que la
 * constante pretendait empecher. Pire, le nombre ne disait rien de <b>quels</b> topics : un
 * service qui ecoute deux topics metier et oublie le {@code .retry-2} de l'un des deux compte
 * toujours deux etages. Le registre, lui, dit la verite : il porte les topics reellement
 * demandes par les {@code @KafkaListener} du contexte.
 *
 * <p><b>WHY un {@link SmartLifecycle} de phase 0</b> et non un {@code ApplicationStartedEvent} :
 * {@code KafkaListenerEndpointRegistry} demarre ses conteneurs a la phase {@code 2147483547}
 * (soit {@code Integer.MAX_VALUE - 100}, verifie par {@code javap -c}). Un bean de phase 0
 * demarre donc avant lui, alors que les conteneurs sont deja enregistres mais pas encore
 * demarres. Echouer la arrete le demarrage sans qu'aucun record n'ait ete lu.
 *
 * <p><b>WHY un {@link Supplier} et non le registre injecte directement.</b> La phase ne suffit
 * pas : {@code DefaultLifecycleProcessor.doStart} demarre d'abord les <b>dependances</b> du bean
 * ({@code getDependenciesForBean}), quelle que soit leur phase. Injecte au constructeur, le
 * registre etait donc une dependance declaree, et il demarrait — donc abonnait ses neuf
 * conteneurs — <b>avant</b> cette verification. Constate le 2026-12-21 : neuf
 * {@code Subscribed to topic} sur le thread {@code main}, puis l'echec. Resoudre le registre
 * <b>dans</b> {@code start()} ne cree aucune dependance de cycle de vie, et la phase redevient
 * ce qui ordonne.
 */
public class RetryStageWiringValidator implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RetryStageWiringValidator.class);

    private final Supplier<ListenerContainerRegistry> registry;
    private final ConsumerReliabilityProperties props;
    private volatile boolean running;

    public RetryStageWiringValidator(Supplier<ListenerContainerRegistry> registry,
                                     ConsumerReliabilityProperties props) {
        this.registry = registry;
        this.props = props;
    }

    @Override
    public void start() {
        validate();
        this.running = true;
    }

    /**
     * @throws IllegalStateException si un topic metier consomme n'a pas exactement les etages
     *         declares. Le message nomme les topics manquants ou en trop : c'est la seule chose
     *         utile a 3 h du matin.
     */
    public void validate() {
        Map<String, Set<Integer>> stagesByBaseTopic = stagesByBaseTopic();
        if (stagesByBaseTopic.isEmpty()) {
            // Aucun @KafkaListener : le profil cloud-stream de notification-service est
            // volontairement nu (temoin de P4-T6). Rien a verifier, et surtout rien a exiger.
            log.debug("aucun conteneur de listener enregistre : verification des etages sans objet");
            return;
        }

        int declared = props.stageCount();
        StringBuilder problems = new StringBuilder();

        stagesByBaseTopic.forEach((baseTopic, stages) -> {
            // Un topic dont seuls les etages sont ecoutes, sans le topic metier, n'est pas une
            // erreur de cablage : c'est le cas d'un service qui ne reprendrait que des reessais.
            // Il n'existe pas ici, mais l'exiger inventerait une regle que rien ne justifie.
            if (!stages.contains(0)) {
                return;
            }
            for (int stage = 1; stage <= declared; stage++) {
                if (!stages.contains(stage)) {
                    problems.append("\n  - aucun listener pour ")
                            .append(baseTopic).append(RetryTopology.RETRY_INFIX).append(stage)
                            .append(" : un echec y serait republie en boucle, partition bloquee");
                }
            }
            stages.stream().filter(stage -> stage > declared).forEach(stage ->
                    problems.append("\n  - listener sur ")
                            .append(baseTopic).append(RetryTopology.RETRY_INFIX).append(stage)
                            .append(" alors qu'aucun delai n'est declare pour cet etage : ")
                            .append("chaque record y partirait en DLT sans attendre"));
        });

        if (!problems.isEmpty()) {
            throw new IllegalStateException(
                    "eda.reliability.stage-delays declare " + declared + " etage(s) de retry, "
                            + "mais le cablage des @KafkaListener ne concorde pas :" + problems);
        }

        log.info("cablage des etages de retry verifie : {} etage(s) declare(s) pour {}",
                declared, stagesByBaseTopic.keySet());
    }

    /**
     * @return pour chaque topic metier, les etages reellement ecoutes. {@code 0} designe le topic
     *         metier lui-meme. Les dead letter topics ({@code RetryTopology.stageOf == -1}) sont
     *         exclus : une DLT n'a pas d'echeance, et un service qui la relit — le rejeu de
     *         {@code notification-service} — le fait avec un consumer a la main, pas un listener.
     */
    private Map<String, Set<Integer>> stagesByBaseTopic() {
        Map<String, Set<Integer>> stages = new LinkedHashMap<>();
        for (String topic : listenedTopics()) {
            int stage = RetryTopology.stageOf(topic);
            if (stage < 0) {
                continue;
            }
            stages.computeIfAbsent(RetryTopology.baseTopicOf(topic), key -> new TreeSet<>())
                    .add(stage);
        }
        return stages;
    }

    private Set<String> listenedTopics() {
        Collection<MessageListenerContainer> containers = registry.get().getAllListenerContainers();
        return containers.stream()
                .map(MessageListenerContainer::getContainerProperties)
                .filter(properties -> properties.getTopics() != null)
                .flatMap(properties -> java.util.Arrays.stream(properties.getTopics()))
                .collect(Collectors.toCollection(java.util.LinkedHashSet::new));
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
     * Phase 0 : avant les {@code 2147483547} de {@code KafkaListenerEndpointRegistry}, donc avant
     * qu'un seul record ne soit consomme.
     */
    @Override
    public int getPhase() {
        return 0;
    }
}
