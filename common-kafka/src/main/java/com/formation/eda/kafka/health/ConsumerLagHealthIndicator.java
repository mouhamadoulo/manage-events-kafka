package com.formation.eda.kafka.health;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Le service suit-il le flux (P11-T6).
 *
 * <h2>Pourquoi le BROKER et non la metrique du client</h2>
 *
 * <p>{@code kafka_consumer_fetch_manager_records_lag} est une jauge <b>client</b> : elle vaut 0
 * a l'arret du trafic et <b>disparait</b> quand le consumer n'est plus la (P11-T3). Le retard
 * d'un groupe dont plus aucun membre ne tourne — precisement le cas ou il explose — y est donc
 * invisible. Un indicateur de sante bati dessus repondrait {@code UP} au moment ou il devrait
 * parler. Ici le retard est lu au broker : offsets commites du groupe contre fin de log.
 *
 * <p>Au passage, cela evite aussi le doublon de series du client Kafka, qui publie chaque topic
 * deux fois — points et underscores — et ferait compter le retard en double.
 *
 * <h2>Les groupes sont DERIVES, jamais declares</h2>
 *
 * <p>La liste vient du registre des conteneurs ({@code getGroupId()} de chacun), et non d'une
 * propriete : une propriete serait une declaration parallele, qui resterait juste pendant qu'un
 * listener disparait — le defaut exact de la constante {@code LISTENED_STAGES} de la phase 7.
 * Corollaire assume : un service sans conteneur de listener (Kafka Streams, qui gere son propre
 * groupe) rend {@code UNKNOWN} avec sa raison, plutot qu'un {@code UP} qui ne mesure rien.
 */
public class ConsumerLagHealthIndicator implements HealthIndicator {

    private final Admin admin;
    private final Supplier<ListenerContainerRegistry> registry;
    private final Duration timeout;
    private final long maxLag;

    public ConsumerLagHealthIndicator(Admin admin, Supplier<ListenerContainerRegistry> registry,
            Duration timeout, long maxLag) {
        this.admin = admin;
        this.registry = registry;
        this.timeout = timeout;
        this.maxLag = maxLag;
    }

    @Override
    public Health health() {
        TreeSet<String> groupes = new TreeSet<>();
        for (MessageListenerContainer conteneur : registry.get().getAllListenerContainers()) {
            String groupe = conteneur.getGroupId();
            if (groupe != null) {
                groupes.add(groupe);
            }
        }
        if (groupes.isEmpty()) {
            // WHY UNKNOWN et non UP : « je n'ai rien trouve a mesurer » n'est pas « tout va
            // bien ». Un UP ici serait le pire des cas — un indicateur vert qui ne regarde rien,
            // soit le faux garde-fou que ce depot paie depuis la phase 7.
            return Health.unknown()
                    .withDetail("reason", "aucun conteneur de listener : groupe gere ailleurs"
                            + " (Kafka Streams, par exemple)")
                    .build();
        }
        try {
            long total = 0;
            Map<String, Object> detail = new LinkedHashMap<>();
            long pireRetard = 0;
            String pirePartition = null;
            for (String groupe : groupes) {
                Map<TopicPartition, OffsetAndMetadata> commites = admin
                        .listConsumerGroupOffsets(groupe)
                        .partitionsToOffsetAndMetadata()
                        .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                if (commites.isEmpty()) {
                    detail.put(groupe, "aucun offset commite");
                    continue;
                }
                Map<TopicPartition, OffsetSpec> fins = new HashMap<>();
                commites.keySet().forEach(tp -> fins.put(tp, OffsetSpec.latest()));
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finDeLog = admin
                        .listOffsets(fins).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS);

                long retardDuGroupe = 0;
                for (Map.Entry<TopicPartition, OffsetAndMetadata> entree : commites.entrySet()) {
                    ListOffsetsResult.ListOffsetsResultInfo fin = finDeLog.get(entree.getKey());
                    if (fin == null) {
                        continue;
                    }
                    long retard = Math.max(0, fin.offset() - entree.getValue().offset());
                    retardDuGroupe += retard;
                    if (retard > pireRetard) {
                        pireRetard = retard;
                        pirePartition = entree.getKey().toString();
                    }
                }
                detail.put(groupe, retardDuGroupe);
                total += retardDuGroupe;
            }
            Health.Builder verdict = total > maxLag
                    ? Health.status(DegradedStatus.DEGRADED)
                    : Health.up();
            verdict.withDetail("totalLag", total).withDetail("maxLag", maxLag);
            if (pirePartition != null) {
                verdict.withDetail("worstPartition", pirePartition)
                        .withDetail("worstPartitionLag", pireRetard);
            }
            detail.forEach((groupe, retard) -> verdict.withDetail("group." + groupe, retard));
            return verdict.build();
        } catch (InterruptedException interruption) {
            Thread.currentThread().interrupt();
            return Health.unknown().withDetail("error", "interrompu").build();
        } catch (Exception echec) {
            // WHY UNKNOWN et non DOWN : ne pas avoir pu MESURER le retard n'est pas un retard.
            // Le broker injoignable a deja son indicateur, qui dira DOWN ; repeter cette panne
            // ici la compterait deux fois, et masquerait l'information propre a celui-la.
            Throwable racine = echec.getCause() != null ? echec.getCause() : echec;
            String message = racine.getMessage();
            return Health.unknown()
                    .withDetail("error", racine instanceof java.util.concurrent.TimeoutException
                            ? "le broker n'a pas repondu dans le delai imparti"
                            : racine.getClass().getSimpleName() + (message == null ? "" : " : " + message))
                    .withDetail("groups", List.copyOf(groupes))
                    .build();
        }
    }
}
