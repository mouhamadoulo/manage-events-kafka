package com.formation.eda.kafka.reliability;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import java.util.Map;
import java.util.function.BiFunction;

/**
 * Le recoverer de la phase 4, qui <b>dit</b> ce qu'il fait.
 *
 * <p><b>Le defaut qu'il corrige, constate en P6-T3 sur l'infra reelle.</b> Un
 * {@code PaymentAuthorized} orphelin a traverse le topic principal, {@code .retry-1},
 * {@code .retry-2}, puis la DLT — et le journal du service ne contenait <b>aucun</b> WARN ni
 * ERROR. Compte exact sur la trace complete : {@code WARN : 0}, {@code ERROR : 0}. Les seules
 * lignes etaient les INFO « reessai depuis ... » poses par nos propres listeners, qui disent qu'un
 * reessai a lieu mais ni pourquoi, ni ou va le message, ni qu'il finit par etre abandonne.
 *
 * <p>spring-kafka journalise ces decisions en DEBUG. C'est defendable pour une bibliotheque — et
 * intenable pour une exploitation : un message abandonne est exactement l'evenement qu'il faut
 * voir, et personne ne tourne en DEBUG en production. La mecanique de fiabilite devenait donc
 * elle-meme une panne silencieuse, ce que tout ce depot s'emploie a traquer.
 *
 * <p>Deux niveaux, et la distinction compte : un passage vers un etage de retry est un
 * <b>WARN</b> (le systeme va reessayer, il n'y a peut-etre rien a faire), un passage en DLT est un
 * <b>ERROR</b> (plus personne ne reprendra ce message tant qu'un humain ne l'aura pas rejoue).
 */
public class LoggingDeadLetterPublishingRecoverer extends DeadLetterPublishingRecoverer {

    private static final Logger log =
            LoggerFactory.getLogger(LoggingDeadLetterPublishingRecoverer.class);

    private final BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinations;

    public LoggingDeadLetterPublishingRecoverer(
            Map<Class<?>, KafkaOperations<?, ?>> templates,
            BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinations) {
        super(templates, destinations);
        this.destinations = destinations;
    }

    /**
     * <b>PIEGE, paye deux fois en P6-T3.</b> Redefinir {@code accept(record, exception)} — la
     * methode de {@code ConsumerRecordRecoverer}, celle que tout appelant semble utiliser — ne
     * produit <b>rien</b>. {@code DeadLetterPublishingRecoverer} implemente
     * {@code ConsumerAwareRecordRecoverer}, dont le {@code accept} a deux arguments est un
     * {@code default} qui delegue a celui-ci, a trois. Le conteneur passe par la version a trois
     * arguments : une redefinition de celle a deux n'est jamais appelee, et le compilateur ne dit
     * rien puisque la methode existe bel et bien.
     *
     * <p>Symptome exact : le message atteignait la DLT (deux copies constatees sur le topic) et la
     * trace restait a {@code WARN : 0, ERROR : 0} — soit la panne meme que cette classe corrige.
     */
    @Override
    public void accept(ConsumerRecord<?, ?> record, @Nullable Consumer<?, ?> consumer,
                       Exception exception) {
        logDecision(record, exception);
        super.accept(record, consumer, exception);
    }

    /**
     * La ligne de journal, isolee de la publication.
     *
     * <p>WHY une methode a part : la publication exige un broker, le journal non. Les separer rend
     * la ligne verifiable par un test sans infrastructure — et c'est elle le livrable de cette
     * classe.
     */
    protected void logDecision(ConsumerRecord<?, ?> record, Exception exception) {
        // Le resolveur est une fonction pure (cf. ConsumerReliabilityConfiguration) : l'appeler ici
        // pour le journal, puis le laisser etre appele par la classe mere, est sans consequence.
        TopicPartition destination = destinations.apply(record, exception);
        String cause = describe(exception);

        if (destination.topic().endsWith(RetryTopology.DLT_SUFFIX)) {
            log.error("ABANDON vers {} : cle={} topic={} partition={} offset={} cause={}",
                    destination.topic(), record.key(), record.topic(),
                    record.partition(), record.offset(), cause);
        } else {
            log.warn("report vers {} : cle={} topic={} partition={} offset={} cause={}",
                    destination.topic(), record.key(), record.topic(),
                    record.partition(), record.offset(), cause);
        }
    }

    /**
     * La cause <b>racine</b>, pas l'enveloppe du conteneur.
     *
     * <p>Le conteneur enveloppe l'exception du listener dans une
     * {@code ListenerExecutionFailedException}. Journaliser l'enveloppe donnerait la meme ligne
     * pour tous les echecs du monde.
     */
    private static String describe(Exception exception) {
        Throwable root = exception;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + " : " + root.getMessage();
    }
}
