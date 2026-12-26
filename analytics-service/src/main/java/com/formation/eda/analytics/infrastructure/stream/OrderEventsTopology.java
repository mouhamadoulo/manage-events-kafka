package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.DomainEvent;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Consumer;

/**
 * Topologie minimale (P9-T1) : lire {@code shop.order.events.v1} comme un FLUX.
 *
 * <p><b>Ce que cette tache prouve, et rien de plus.</b> Que le binder Kafka Streams est cable :
 * l'{@code application.id} existe, les topics internes sont crees, un record traverse la
 * topologie. Les agregations fenetrees (P9-T2), la {@code KTable} de stock (P9-T3) et les
 * {@code state stores} interrogeables (P9-T6) viennent ensuite. Une topologie minimale d'abord,
 * parce qu'une agregation qui ne produit rien ne dit pas SI le defaut est dans l'agregation ou
 * dans le cablage.
 *
 * <p><b>La difference de fond avec les cinq services de la saga</b> (ADR-002) n'est pas la
 * syntaxe, c'est l'unite de travail. Un {@code @KafkaListener} recoit UN record et decide ;
 * ici on decrit une fois pour toutes un graphe de transformations, et c'est le moteur Streams
 * qui le fait tourner, avec son propre thread, ses state stores et ses topics internes. C'est
 * pour cela que le prochain {@code kafka-topics.sh --list} montrera des topics que personne
 * n'a declares (P9-T7) : la topologie en cree pour son propre compte.
 *
 * <p><b>Pourquoi {@code Consumer} et non {@code Function}.</b> Cette topologie ne publie rien.
 * Une {@code Function<KStream, KStream>} exigerait un binding de sortie, donc un topic de
 * destination, donc un contrat a tenir — pour ne rien y ecrire. Le jour ou une agregation sort
 * d'ici, cela deviendra une {@code Function} et le binding {@code -out-0} apparaitra.
 *
 * <p><b>Le nom de la methode est de la configuration.</b> Il donne le nom de la fonction, donc
 * celui des bindings ({@code orderEventsAnalytics-in-0}) et de {@code spring.cloud.function
 * .definition}. Renommer la methode renomme trois lignes d'{@code application.yml}, sans qu'un
 * compilateur ne le signale — meme couplage discret que pour {@code CloudStreamOrderConsumer}
 * de {@code notification-service}.
 */
@Configuration
public class OrderEventsTopology {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsTopology.class);

    /**
     * {@code peek} et non {@code foreach} : {@code peek} laisse passer le flux, donc la suite de
     * la topologie peut s'y greffer sans deplacer cette journalisation. {@code foreach} est
     * terminal — il faudrait le supprimer pour ajouter quoi que ce soit apres.
     *
     * <p>La cle est l'{@code orderId} (CLAUDE.md §2), donc tous les evenements d'une commande
     * arrivent dans la meme partition, dans l'ordre. C'est ce qui rendra les agregations par
     * commande correctes sans travail supplementaire ; ce n'est pas vrai pour une agregation par
     * CLIENT, qui devra passer par un {@code repartition} explicite (P9-T5).
     */
    @Bean
    public Consumer<KStream<String, DomainEvent>> orderEventsAnalytics() {
        return stream -> stream.peek((orderId, event) -> {
            if (event == null) {
                // Tombstone : legitime sur un topic compacte, et shop.order.events.v1 ne l'est
                // pas. Un null ici signale donc une anomalie, pas une suppression.
                log.warn("[streams] record a valeur nulle sur la cle {} — inattendu sur un topic "
                        + "en retention par duree", orderId);
                return;
            }
            log.info("[streams] {} cle={} occurredAt={}",
                    event.envelope().eventType(),
                    orderId,
                    event.envelope().occurredAt());
        });
    }
}
