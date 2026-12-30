package com.formation.eda.kafka.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.formation.eda.kafka.outbox.OutboxRepository;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Le contrat des trois indicateurs (P11-T6).
 *
 * <p>Ce qui est teste ici n'est pas « l'indicateur rend UP quand tout va bien » — cela se voit a
 * l'oeil des le premier demarrage. Ce sont les trois choix qui ne se voient pas : quel statut
 * pour quelle panne, un echec de MESURE qui n'est pas une panne, et un message d'erreur
 * reellement lisible.
 */
@DisplayName("les indicateurs de sante")
class HealthIndicatorsTest {

    @Nested
    @DisplayName("le broker")
    class Broker {

        @Test
        @DisplayName("rend DOWN avec un message lisible quand le broker ne repond pas")
        void downWithAReadableMessage() {
            Admin admin = mock(Admin.class);
            when(admin.describeCluster()).thenThrow(new org.apache.kafka.common.errors.TimeoutException());

            Health sante = new KafkaBrokerHealthIndicator(admin, Duration.ofMillis(50)).health();

            assertThat(sante.getStatus()).isEqualTo(Status.DOWN);
            // La panne la plus frequente de cette sonde porte un message NULL : le detail valait
            // litteralement « TimeoutException: null », mesure a l'appui sur le broker arrete.
            assertThat(String.valueOf(sante.getDetails().get("error")))
                    .doesNotContain("null")
                    .isNotBlank();
        }

        @Test
        @DisplayName("rend UP avec l'identifiant du cluster")
        void upWithClusterId() throws Exception {
            Admin admin = mock(Admin.class);
            DescribeClusterResult resultat = mock(DescribeClusterResult.class);
            when(resultat.clusterId()).thenReturn(KafkaFuture.completedFuture("cluster-1"));
            when(resultat.nodes()).thenReturn(KafkaFuture.completedFuture(
                    List.of(new Node(0, "localhost", 9092))));
            when(admin.describeCluster()).thenReturn(resultat);

            Health sante = new KafkaBrokerHealthIndicator(admin, Duration.ofSeconds(1)).health();

            assertThat(sante.getStatus()).isEqualTo(Status.UP);
            assertThat(sante.getDetails()).containsEntry("clusterId", "cluster-1")
                    .containsEntry("nodes", 1);
        }
    }

    @Nested
    @DisplayName("le retard de consommation")
    class Lag {

        @Test
        @DisplayName("degrade au-dela du seuil, et nomme la pire partition")
        void degradedAboveThreshold() {
            Health sante = lagIndicator(5, 120, 42).health();

            assertThat(sante.getStatus()).isEqualTo(DegradedStatus.DEGRADED);
            assertThat(sante.getDetails()).containsEntry("totalLag", 78L)
                    .containsEntry("worstPartitionLag", 78L);
        }

        @Test
        @DisplayName("reste UP sous le seuil")
        void upBelowThreshold() {
            assertThat(lagIndicator(1000, 120, 42).health().getStatus()).isEqualTo(Status.UP);
        }

        @Test
        @DisplayName("sans conteneur, rend UNKNOWN et dit pourquoi — jamais UP")
        void unknownWithoutContainers() {
            ListenerContainerRegistry vide = mock(ListenerContainerRegistry.class);
            when(vide.getAllListenerContainers()).thenReturn(List.of());

            Health sante = new ConsumerLagHealthIndicator(mock(Admin.class), () -> vide,
                    Duration.ofSeconds(1), 10).health();

            // UP serait le pire des cas : un indicateur vert qui ne mesure rien, soit le faux
            // garde-fou que ce depot paie depuis la constante LISTENED_STAGES de la phase 7.
            assertThat(sante.getStatus()).isEqualTo(Status.UNKNOWN);
            assertThat(String.valueOf(sante.getDetails().get("reason"))).contains("aucun conteneur");
        }

        @Test
        @DisplayName("un echec de MESURE rend UNKNOWN, pas DOWN")
        void measurementFailureIsNotAFailure() {
            ListenerContainerRegistry registre = registreAvecGroupe("order-service");
            Admin admin = mock(Admin.class);
            when(admin.listConsumerGroupOffsets(anyString()))
                    .thenThrow(new org.apache.kafka.common.errors.TimeoutException());

            Health sante = new ConsumerLagHealthIndicator(admin, () -> registre,
                    Duration.ofMillis(50), 10).health();

            // Ne pas avoir pu mesurer le retard n'est pas un retard. Rendre DOWN ici compterait
            // la panne du broker une seconde fois, et masquerait l'information propre a celle-ci.
            assertThat(sante.getStatus()).isEqualTo(Status.UNKNOWN);
            assertThat(String.valueOf(sante.getDetails().get("error"))).doesNotContain("null");
        }

        private ConsumerLagHealthIndicator lagIndicator(long seuil, long fin, long commite) {
            ListenerContainerRegistry registre = registreAvecGroupe("order-service");
            TopicPartition tp = new TopicPartition("shop.order.events.v1", 0);
            Admin admin = mock(Admin.class);

            ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
            when(offsets.partitionsToOffsetAndMetadata()).thenReturn(
                    KafkaFuture.completedFuture(Map.of(tp, new OffsetAndMetadata(commite))));
            when(admin.listConsumerGroupOffsets(anyString())).thenReturn(offsets);

            ListOffsetsResult fins = mock(ListOffsetsResult.class);
            ListOffsetsResult.ListOffsetsResultInfo info =
                    new ListOffsetsResult.ListOffsetsResultInfo(fin, 0L, java.util.Optional.empty());
            when(fins.all()).thenReturn(KafkaFuture.completedFuture(Map.of(tp, info)));
            when(admin.listOffsets(any())).thenReturn(fins);

            return new ConsumerLagHealthIndicator(admin, () -> registre, Duration.ofSeconds(1), seuil);
        }

        private ListenerContainerRegistry registreAvecGroupe(String groupe) {
            MessageListenerContainer conteneur = mock(MessageListenerContainer.class);
            when(conteneur.getGroupId()).thenReturn(groupe);
            ListenerContainerRegistry registre = mock(ListenerContainerRegistry.class);
            when(registre.getAllListenerContainers()).thenReturn(List.of(conteneur));
            return registre;
        }
    }

    @Nested
    @DisplayName("l'outbox")
    class Outbox {

        @Test
        @DisplayName("une seule ligne en quarantaine suffit a degrader")
        void oneQuarantinedRowIsEnough() {
            // WHY des la premiere : cette ligne a deja echoue maxAttempts fois. Ce n'est pas un
            // retard, c'est un evenement qui ne partira plus sans intervention.
            Health sante = outbox(1, 1, 0).health();

            assertThat(sante.getStatus()).isEqualTo(DegradedStatus.DEGRADED);
            assertThat(String.valueOf(sante.getDetails().get("reasons"))).contains("quarantaine");
        }

        @Test
        @DisplayName("une seule ligne VIEILLE degrade, la ou le nombre seul ne verrait rien")
        void ageAloneDegrades() {
            // Le cas reel qui a motive les trois chiffres : une ligne, vieille de onze jours,
            // trouvee dans order-service des le premier demarrage de cet indicateur.
            Health sante = outbox(1, 0, 949_573).health();

            assertThat(sante.getStatus()).isEqualTo(DegradedStatus.DEGRADED);
            assertThat(String.valueOf(sante.getDetails().get("reasons"))).contains("plus vieille");
        }

        @Test
        @DisplayName("une rafale recente reste UP")
        void aRecentBurstStaysUp() {
            assertThat(outbox(400, 0, 2).health().getStatus()).isEqualTo(Status.UP);
        }

        @Test
        @DisplayName("la base inaccessible rend DOWN : aucun autre indicateur ne le dirait")
        void databaseFailureIsDown() {
            OutboxRepository depot = mock(OutboxRepository.class);
            when(depot.pendingCount()).thenThrow(new IllegalStateException("pool epuise"));

            Health sante = new OutboxHealthIndicator(depot, 500, Duration.ofMinutes(5)).health();

            assertThat(sante.getStatus()).isEqualTo(Status.DOWN);
        }

        private OutboxHealthIndicator outbox(long enAttente, long quarantaine, double age) {
            OutboxRepository depot = mock(OutboxRepository.class);
            when(depot.pendingCount()).thenReturn(enAttente);
            when(depot.quarantinedCount()).thenReturn(quarantaine);
            when(depot.oldestPendingAgeSeconds()).thenReturn(age);
            return new OutboxHealthIndicator(depot, 500, Duration.ofMinutes(5));
        }
    }

    @Nested
    @DisplayName("le cache")
    class Cache {

        @Test
        @DisplayName("ne sonde qu'une fois pendant la duree de vie, puis a nouveau apres")
        void probesOncePerTtl() {
            AtomicInteger sondages = new AtomicInteger();
            HealthIndicator compteur = () -> {
                sondages.incrementAndGet();
                return Health.up().build();
            };
            CachedHealthIndicator cache = new CachedHealthIndicator(compteur, Duration.ofMillis(200));

            cache.health();
            cache.health();
            cache.health();
            assertThat(sondages).hasValue(1);

            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                cache.health();
                assertThat(sondages).hasValueGreaterThan(1);
            });
        }

        @Test
        @DisplayName("une duree nulle desactive le cache")
        void zeroDisablesTheCache() {
            AtomicInteger sondages = new AtomicInteger();
            HealthIndicator compteur = () -> {
                sondages.incrementAndGet();
                return Health.up().build();
            };
            CachedHealthIndicator cache = new CachedHealthIndicator(compteur, Duration.ZERO);

            cache.health();
            cache.health();

            assertThat(sondages).hasValue(2);
        }
    }
}
