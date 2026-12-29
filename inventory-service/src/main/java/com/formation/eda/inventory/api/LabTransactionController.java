package com.formation.eda.inventory.api;

import com.formation.eda.events.Topics;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Outillage de l'experience P7-T4. <b>Profil {@code lab} uniquement.</b>
 *
 * <p>La question de la tache est : « un crash au milieu d'une transaction laisse-t-il voir le
 * message abandonne ? ». Elle ne se lit pas, elle se provoque. Il faut pouvoir, a la demande,
 * produire les <b>trois</b> fins possibles d'une transaction et aller regarder le topic avec les
 * deux niveaux d'isolation :
 * <ul>
 *   <li>{@code /commit} : le cas normal, le temoin. Sans lui, « le consumer ne voit rien » ne
 *       prouverait rien — un consumer mal configure ne voit rien non plus ;</li>
 *   <li>{@code /abort} : l'abandon <b>propre</b>. Le producteur ecrit un marqueur d'abandon, donc
 *       le dernier offset stable (LSO) avance tout de suite et un lecteur {@code read_committed}
 *       passe outre les records sans attendre ;</li>
 *   <li>{@code /hang} : le <b>vrai</b> crash. La transaction reste OUVERTE. C'est un cas
 *       qualitativement different du precedent, et c'est le seul qui merite le mot « crash » :
 *       aucun marqueur n'est ecrit, le LSO reste colle avant les records, et un lecteur
 *       {@code read_committed} <b>attend</b> — il ne saute pas les records, il ne peut rien livrer
 *       de ce qui les suit non plus — jusqu'a ce que le broker declare la transaction expiree
 *       ({@code transaction.timeout.ms}) et ecrive le marqueur d'abandon a la place du producteur
 *       disparu.</li>
 * </ul>
 *
 * <p><b>WHY un producteur a nous, avec son propre prefixe transactionnel.</b> Deux fabriques qui
 * partagent un prefixe se barrierent dans la meme JVM : chaque {@code DefaultKafkaProducerFactory}
 * a sa propre strategie de suffixe, donc son propre compteur partant de 0, et la seconde a appeler
 * {@code initTransactions()} barriere la premiere, qui leve {@code ProducerFencedException} a son
 * commit suivant (piege paye en P7-T1). Un prefixe {@code ...lab-} garde l'experience etanche au
 * producteur de la saga.
 *
 * <p><b>WHY un topic a part</b> : voir {@link Topics#LAB_TRANSACTIONS}. Abandonner des records et
 * laisser une transaction pendante sur un topic metier y figerait le LSO et bloquerait les
 * consumers {@code read_committed} de la saga.
 *
 * <p><b>WHY des valeurs en chaine de caracteres</b> et non des evenements du contrat : le topic du
 * laboratoire n'a aucun schema enregistre, et {@code auto.register.schemas=false}. Y publier un
 * evenement echouerait sur le registre, pour une experience qui ne porte pas sur la serialisation.
 *
 * <p><b>Ce que {@code /hang} fuit, exprès.</b> Le producteur n'est ni commite, ni abandonne, ni
 * ferme : c'est la definition meme du scenario. L'appel rend la main pour que l'operateur puisse
 * tuer le processus pendant que la transaction est ouverte. Ce controleur n'existe donc que sous
 * profil {@code lab}, sur un port lie a la boucle locale (CLAUDE.md §1), et jamais en production.
 */
@RestController
@RequestMapping("/lab/transactions")
@Profile("lab")
public class LabTransactionController {

    private static final Logger log = LoggerFactory.getLogger(LabTransactionController.class);

    private static final int MAX_COUNT = 50;

    private final String bootstrapServers;
    private final String transactionIdPrefix;

    /** Garde les producteurs de {@code /hang} en vie : sans cela, le GC les fermerait. */
    private final List<Producer<String, String>> hungProducers = new ArrayList<>();

    public LabTransactionController(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${spring.kafka.producer.transaction-id-prefix}") String transactionIdPrefix) {
        this.bootstrapServers = bootstrapServers;
        this.transactionIdPrefix = transactionIdPrefix;
    }

    @PostMapping("/commit")
    public Map<String, Object> commit(@RequestParam(defaultValue = "3") int count,
                                      @RequestParam(defaultValue = "commit") String tag,
                                      @RequestParam(defaultValue = "60000") int transactionTimeoutMs) {
        return run(count, tag, transactionTimeoutMs, Ending.COMMIT);
    }

    @PostMapping("/abort")
    public Map<String, Object> abort(@RequestParam(defaultValue = "3") int count,
                                     @RequestParam(defaultValue = "abort") String tag,
                                     @RequestParam(defaultValue = "60000") int transactionTimeoutMs) {
        return run(count, tag, transactionTimeoutMs, Ending.ABORT);
    }

    @PostMapping("/hang")
    public Map<String, Object> hang(@RequestParam(defaultValue = "3") int count,
                                    @RequestParam(defaultValue = "hang") String tag,
                                    @RequestParam(defaultValue = "60000") int transactionTimeoutMs) {
        return run(count, tag, transactionTimeoutMs, Ending.LEAVE_OPEN);
    }

    private enum Ending { COMMIT, ABORT, LEAVE_OPEN }

    private Map<String, Object> run(int count, String tag, int transactionTimeoutMs, Ending ending) {
        if (count < 1 || count > MAX_COUNT) {
            throw new IllegalArgumentException("count doit etre entre 1 et " + MAX_COUNT);
        }
        if (transactionTimeoutMs < 1000 || transactionTimeoutMs > 900_000) {
            throw new IllegalArgumentException("transactionTimeoutMs doit etre entre 1000 et 900000");
        }

        // WHY Locale.ROOT : « COMMIT » porte un I, et toLowerCase() nu suit la locale par defaut
        // de la JVM — en turc il rend « commıt » (i sans point). Le prefixe transactionnel doit
        // etre STABLE d'un redemarrage a l'autre, sinon la transaction laissee ouverte par
        // l'incarnation precedente n'est clôturee qu'au bout de transactional.id.expiration.ms,
        // soit 7 jours par defaut (CLAUDE.md §5). Une locale ne doit pas pouvoir decider de cela.
        String prefix = transactionIdPrefix + "lab-"
                + ending.name().toLowerCase(Locale.ROOT) + "-";
        DefaultKafkaProducerFactory<String, String> factory = producerFactory(prefix, transactionTimeoutMs);
        Producer<String, String> producer = factory.createProducer();

        List<String> keys = new ArrayList<>();
        try {
            // WHY pas d'initTransactions() ici : DefaultKafkaProducerFactory.createProducer()
            // delegue a doCreateTxProducer quand la fabrique a un prefixe transactionnel, et
            // CELLE-CI appelle deja initTransactions() (verifie par javap -c : la methode porte
            // meme les messages d'erreur "initTransactions() failed"). Un second appel leve, et
            // l'endpoint repondait 500 sans un mot utile dans le corps de la reponse. Le reflexe
            // vient du KafkaProducer NU, ou l'appel est au contraire obligatoire.
            producer.beginTransaction();
            for (int i = 0; i < count; i++) {
                String key = tag + "-" + i;
                keys.add(key);
                producer.send(new ProducerRecord<>(
                        Topics.LAB_TRANSACTIONS, key,
                        "%s #%d a %s".formatted(tag, i, Instant.now())));
            }
            // WHY flush avant de decider : sans lui, les records de /hang pourraient n'avoir jamais
            // quitte le buffer, et l'experience mesurerait un envoi qui n'a pas eu lieu plutot
            // qu'une transaction laissee ouverte. Un record abandonne est ECRIT dans le log ; c'est
            // tout l'interet du scenario, et cela se verifie en read_uncommitted.
            producer.flush();

            switch (ending) {
                case COMMIT -> {
                    producer.commitTransaction();
                    producer.close();
                    factory.destroy();
                }
                case ABORT -> {
                    producer.abortTransaction();
                    producer.close();
                    factory.destroy();
                }
                case LEAVE_OPEN -> {
                    synchronized (hungProducers) {
                        hungProducers.add(producer);
                    }
                    log.warn("""
                            transaction LAISSEE OUVERTE sur {} ({} records, prefixe {}, \
                            transaction.timeout.ms={}). Tuer ce processus MAINTENANT pour observer \
                            le LSO fige : un consumer read_committed attendra l'expiration.""",
                            Topics.LAB_TRANSACTIONS, count, prefix, transactionTimeoutMs);
                }
            }
        } catch (RuntimeException e) {
            if (ending != Ending.LEAVE_OPEN) {
                producer.close();
                factory.destroy();
            }
            throw e;
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ending", ending.name());
        result.put("topic", Topics.LAB_TRANSACTIONS);
        result.put("count", count);
        result.put("keys", keys);
        result.put("transactionIdPrefix", prefix);
        result.put("transactionTimeoutMs", transactionTimeoutMs);
        result.put("pid", ProcessHandle.current().pid());
        return result;
    }

    private DefaultKafkaProducerFactory<String, String> producerFactory(String prefix, int timeoutMs) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // WHY explicite : transaction.timeout.ms est la duree au bout de laquelle le BROKER declare
        // la transaction expiree et ecrit le marqueur d'abandon a la place du producteur disparu.
        // C'est donc exactement la duree pendant laquelle un lecteur read_committed restera bloque
        // apres un crash. Le rendre reglable est ce qui permet de la mesurer.
        configs.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, timeoutMs);
        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        factory.setTransactionIdPrefix(prefix);
        return factory;
    }
}
