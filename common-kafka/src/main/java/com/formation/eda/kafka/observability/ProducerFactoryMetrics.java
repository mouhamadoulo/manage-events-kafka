package com.formation.eda.kafka.observability;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.MicrometerProducerListener;

/**
 * Branche les metriques Micrometer sur une fabrique de producteur <b>construite a la main</b>
 * (P11-T1).
 *
 * <p><b>Le defaut que ceci corrige, et pourquoi il est muet.</b> Boot instrumente ses producteurs
 * par un {@code DefaultKafkaProducerFactoryCustomizer}
 * ({@code KafkaMetricsAutoConfiguration#kafkaProducerMetrics}, verifie par {@code javap}), et
 * {@code KafkaAutoConfiguration} n'applique ces customizers qu'a <b>sa propre</b> fabrique. Ce
 * depot en construit deux autres — celle de l'outbox (horloges courtes) et celle de la DLT brute
 * (serialiseurs differents) — par {@code new DefaultKafkaProducerFactory<>(configs)}, donc hors de
 * portee du customizer.
 *
 * <p>Mesure avant correction, sur {@code order-service} apres cinq publications reelles :
 * {@code spring_kafka_template_seconds_count{name="outboxKafkaTemplate"}} valait <b>5</b>, et le
 * nombre de familles {@code kafka_producer_*} exposees valait <b>0</b>. Autrement dit le chemin
 * d'ecriture le plus important du service — celui par lequel passe chaque evenement metier —
 * n'avait <b>aucune</b> metrique de client : ni taux d'erreur, ni latence de requete, ni octets
 * envoyes, ni taille de lot. Rien ne le signale : les metriques absentes ne lèvent pas, et les
 * timers de {@code KafkaTemplate}, eux, etaient bien la — ce qui rend la lacune encore plus facile
 * a manquer, puisque le tableau de bord n'est pas vide.
 *
 * <p><b>WHY aucun tag supplementaire.</b> Le reflexe serait d'etiqueter la fabrique
 * ({@code Tag.of("factory", "outbox")}) pour la distinguer. Et rien ne l'interdit : mesure faite,
 * un {@code PrometheusMeterRegistry} <b>accepte</b> deux meters de meme nom aux cles de tags
 * differentes et rend les deux series a la collecte (voir
 * {@code ObservabilityWiringTest#prometheusAcceptsTwoMetersOfTheSameNameWithDifferentTagKeys}).
 * C'est bien pour cela qu'on s'en abstient : les producteurs de Boot sont instrumentes <b>sans</b>
 * ce tag, donc l'etiqueter ici le poserait sur la moitie des producteurs seulement, et une requete
 * {@code sum by (factory)} rangerait les autres dans une etiquette vide — sans qu'aucune erreur
 * n'apparaisse jamais. La distinction passe donc par le {@code client.id}, qui est un reglage
 * <b>Kafka</b> : meme cle de tag pour tout le monde, valeur differente.
 */
public final class ProducerFactoryMetrics {

    private ProducerFactoryMetrics() {
    }

    /**
     * Pose un {@code client.id} lisible dans la configuration, avant construction de la fabrique.
     *
     * <p>A appeler sur la <b>map</b>, pas sur la fabrique : {@code client.id} est lu par le
     * constructeur du {@code KafkaProducer}, donc le poser apres coup n'aurait aucun effet. Sans
     * lui, Kafka numerote {@code producer-1}, {@code producer-2}… dans l'ordre de CREATION, qui
     * depend du trafic : l'etiquette d'une metrique designerait un producteur different d'un
     * demarrage a l'autre.
     */
    public static void nameClient(Map<String, Object> configs, String clientId) {
        configs.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
    }

    /**
     * Attache l'ecouteur Micrometer, si un registre existe.
     *
     * <p>{@link ObjectProvider} et non le bean : {@code common-kafka} est aussi utilise par des
     * tests et des contextes sans actuator. Exiger un {@code MeterRegistry} empecherait leur
     * demarrage, pour une fonction d'observation.
     */
    public static void instrument(DefaultKafkaProducerFactory<?, ?> factory,
            ObjectProvider<MeterRegistry> meterRegistries) {
        MeterRegistry registry = meterRegistries.getIfAvailable();
        if (registry != null) {
            factory.addListener(new MicrometerProducerListener<>(registry));
        }
    }
}
