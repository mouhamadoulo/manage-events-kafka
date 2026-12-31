package com.formation.eda.kafka.outbox;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ce qui distingue un echec que le temps repare d'un echec que le temps n'arrangera pas.
 *
 * <p>Origine : l'experience de panne de P11-T7. Broker coupe, {@code POST /orders} repond
 * <b>202</b>, et l'{@code OrderPlaced} part en quarantaine <b>22,7 s</b> plus tard — dix tours
 * a 2,5 s sur un {@code TimeoutException: Topic shop.order.events.v1 not present in metadata},
 * c'est-a-dire l'echec le plus transitoire qui soit, compte comme un evenement malforme. La
 * quarantaine arretant l'agregat, l'{@code OrderCancelled} ecrit ensuite par le balayage
 * d'expiration restait bloque derriere : la commande etait annulee en base et personne en aval
 * n'en savait rien.
 *
 * <p>La frontiere n'est pas inventee : c'est celle de Kafka lui-meme,
 * {@link org.apache.kafka.common.errors.RetriableException}. Hierarchie verifiee au bytecode
 * (kafka-clients 4.4.0) : {@code TimeoutException} en herite directement, et
 * {@code InvalidMetadataException} — donc {@code NetworkException},
 * {@code UnknownTopicOrPartitionException}, {@code NotLeaderOrFollowerException} — en herite par
 * {@code RefreshRetriableException}. A l'inverse {@code SerializationException} descend de
 * {@code KafkaException}, et {@code RecordTooLargeException} comme
 * {@code TopicAuthorizationException} de {@code ApiException} : aucune n'est retriable.
 */
class OutboxRetryPolicyTest {

    @Nested
    @DisplayName("ce qui est transitoire")
    class Transitoire {

        @Test
        @DisplayName("l'echec exact de P11-T7 est transitoire")
        void theExactFailureOfP11T7IsTransient() {
            // Le message est recopie du journal du 2026-12-30, a la lettre.
            Throwable cause = new TimeoutException(
                    "Topic shop.order.events.v1 not present in metadata after 2000 ms.");

            assertThat(OutboxRetryPolicy.isTransient(cause)).isTrue();
        }

        @Test
        @DisplayName("les echecs de metadonnees et de reseau sont transitoires")
        void metadataAndNetworkFailuresAreTransient() {
            assertThat(OutboxRetryPolicy.isTransient(new NetworkException("node -1 down"))).isTrue();
            assertThat(OutboxRetryPolicy.isTransient(
                    new UnknownTopicOrPartitionException("inconnu"))).isTrue();
        }

        @Test
        @DisplayName("une cause retriable enfouie sous des enveloppes compte")
        void aRetriableCauseBuriedUnderWrappersCounts() {
            // WHY toute la CHAINE et non la seule racine : le chemin reel passe par le
            // CompletableFuture du producteur, donc par CompletionException puis
            // ExecutionException ; et un serialiseur Confluent peut envelopper un timeout du
            // Schema Registry dans une exception qui, elle, n'est pas retriable. Ne regarder
            // que la racine, ou que le sommet, rate l'un ou l'autre de ces deux cas.
            Throwable chaine = new CompletionException(new ExecutionException(
                    new KafkaException("envoi impossible",
                            new TimeoutException("Topic non present"))));

            assertThat(OutboxRetryPolicy.isTransient(chaine)).isTrue();
        }

        @Test
        @DisplayName("une chaine cyclique ne boucle pas")
        void acyclicChainDoesNotLoop() {
            // Sans garde, le parcours de la chaine tourne a l'infini DANS le chemin d'echec,
            // donc le polling de l'outbox se fige en silence.
            //
            // WHY un cycle a DEUX exceptions et non une seule : `initCause(this)` est refuse par
            // la JVM — « Self-causation not permitted », leve a l'appel. La premiere version de
            // ce test echouait donc sur sa propre preparation, ce qui a l'ecran ressemble a un
            // echec du code teste. Un cycle de longueur 2, lui, se construit sans un mot.
            RuntimeException premiere = new RuntimeException("a");
            RuntimeException seconde = new RuntimeException("b", premiere);
            premiere.initCause(seconde);

            assertThat(OutboxRetryPolicy.isTransient(premiere)).isFalse();
        }
    }

    @Nested
    @DisplayName("ce qui est definitif")
    class Definitif {

        @Test
        @DisplayName("un payload hors contrat n'est pas transitoire")
        void apayloadOutOfContractIsNotTransient() {
            assertThat(OutboxRetryPolicy.isTransient(
                    new SerializationException("hors schema"))).isFalse();
        }

        @Test
        @DisplayName("un record trop gros et une autorisation refusee ne sont pas transitoires")
        void atooLargeRecordAndADeniedAuthorizationAreNotTransient() {
            assertThat(OutboxRetryPolicy.isTransient(
                    new RecordTooLargeException("2 Mo"))).isFalse();
            assertThat(OutboxRetryPolicy.isTransient(
                    new TopicAuthorizationException("refuse"))).isFalse();
        }

        @Test
        @DisplayName("un bug applicatif n'est pas transitoire")
        void anApplicationBugIsNotTransient() {
            assertThat(OutboxRetryPolicy.isTransient(
                    new IllegalStateException("null quelque part"))).isFalse();
        }
    }

    @Nested
    @DisplayName("le report")
    class Report {

        @Test
        @DisplayName("le delai croit avec les tentatives et reste borne")
        void thedelayGrowsWithAttemptsAndStaysBounded() {
            Duration base = Duration.ofSeconds(1);
            Duration plafond = Duration.ofSeconds(60);

            long un = OutboxRetryPolicy.backoff(1, base, plafond, 0).toMillis();
            long deux = OutboxRetryPolicy.backoff(2, base, plafond, 0).toMillis();
            long quatre = OutboxRetryPolicy.backoff(4, base, plafond, 0).toMillis();

            assertThat(un).isEqualTo(1_000);
            assertThat(deux).isEqualTo(2_000);
            assertThat(quatre).isEqualTo(8_000);
            // WHY un plafond : sans lui, 2^n deborde et une panne d'une heure repousse la ligne
            // a plusieurs annees — une ligne qui ne reessaie plus est aussi perdue qu'une ligne
            // en quarantaine, sans meme en porter la marque.
            assertThat(OutboxRetryPolicy.backoff(40, base, plafond, 0)).isEqualTo(plafond);
            assertThat(OutboxRetryPolicy.backoff(Integer.MAX_VALUE, base, plafond, 0))
                    .isEqualTo(plafond);
        }

        @Test
        @DisplayName("le jitter disperse les instances sans jamais rendre un delai negatif")
        void thejitterSpreadsInstancesWithoutEverGivingANegativeDelay() {
            Duration base = Duration.ofSeconds(1);
            Duration plafond = Duration.ofSeconds(60);

            boolean vuDifferent = false;
            long reference = OutboxRetryPolicy.backoff(3, base, plafond, 0).toMillis();
            for (int i = 0; i < 200; i++) {
                long avecJitter = OutboxRetryPolicy.backoff(3, base, plafond, 1_000).toMillis();
                assertThat(avecJitter).isPositive();
                assertThat(avecJitter).isBetween(reference - 1_000, reference + 1_000);
                vuDifferent |= avecJitter != reference;
            }
            assertThat(vuDifferent).isTrue();
        }

        @Test
        @DisplayName("la premiere tentative n'est pas reportee d'un delai nul")
        void thefirstAttemptIsNotDeferredByZero() {
            // attempts vaut 0 avant le premier echec : le premier report doit valoir la base,
            // pas 2^-1.
            assertThat(OutboxRetryPolicy.backoff(0, Duration.ofSeconds(1), Duration.ofSeconds(60), 0))
                    .isEqualTo(Duration.ofSeconds(1));
        }
    }
}
