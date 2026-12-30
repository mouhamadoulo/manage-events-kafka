package com.formation.eda.kafka.observability;

import static com.formation.eda.kafka.observability.AlertingRulesTest.withoutComments;
import static com.formation.eda.kafka.observability.ObservabilityWiringTest.repositoryRoot;
import static com.formation.eda.kafka.observability.ObservabilityWiringTest.serviceConfigurations;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Garde-fous du journal structure (P11-T5).
 *
 * <p>Comme pour le tracing, rien ici ne se compile : un service sans la cle de format continue
 * d'ecrire un journal parfaitement lisible — simplement illisible par une machine —, et un
 * intercepteur non enregistre ne provoque aucune erreur, juste un champ qui manque.
 */
@DisplayName("le cablage du journal structure")
class StructuredLoggingWiringTest {

    @Test
    @DisplayName("chaque service ecrit un journal structure, format surchargeable")
    void everyServiceLogsStructured() throws Exception {
        Path root = repositoryRoot();
        List<String> sansFormat = new ArrayList<>();
        List<String> nonSurchargeable = new ArrayList<>();
        for (String module : serviceConfigurations().keySet()) {
            String yaml = withoutComments(Files.readString(
                    root.resolve(module).resolve("src/main/resources/application.yml"),
                    StandardCharsets.UTF_8));
            if (!yaml.contains("structured:") || !yaml.contains("console:")) {
                sansFormat.add(module);
            } else if (!yaml.contains("console: ${LOG_FORMAT:")) {
                // Un format en dur rendrait le journal illisible a l'oeil sans echappatoire, et
                // tout le travail de ce depot consiste a LIRE des journaux. La variable est donc
                // le reglage, pas une commodite.
                nonSurchargeable.add(module);
            }
        }
        assertThat(sansFormat).as("ces services n'ecrivent pas de journal structure").isEmpty();
        assertThat(nonSurchargeable).as("ces services figent le format du journal").isEmpty();
    }

    @Test
    @DisplayName("l'intercepteur de correlation precede celui de deduplication")
    void theCorrelationInterceptorComesFirst() throws Exception {
        // WHY l'ORDRE est une assertion et non un detail : `CompositeRecordInterceptor.intercept`
        // s'arrete au premier delegue qui rend null (verifie au bytecode), et la deduplication
        // rend null sur un doublon. Placee en premier, elle priverait donc la ligne « doublon
        // saute » du correlationId — la ligne meme qu'on cherche quand un evenement n'a rien
        // produit. Rien ne signalerait l'inversion : les deux ordres compilent et fonctionnent.
        String configuration = Files.readString(repositoryRoot().resolve(
                "common-kafka/src/main/java/com/formation/eda/kafka/reliability"
                        + "/ConsumerReliabilityConfiguration.java"), StandardCharsets.UTF_8);

        long fabriques = compte(configuration, "new ConcurrentKafkaListenerContainerFactory<>()");
        long chaines = compte(configuration,
                "chain(correlationIdRecordInterceptor, idempotentRecordInterceptor)");
        assertThat(fabriques).as("plus aucune fabrique : chemin faux ?").isPositive();
        assertThat(chaines)
                .as("toute fabrique doit enchainer les deux intercepteurs, correlation en tete")
                .isEqualTo(fabriques);

        // Et le sens inverse : plus aucune fabrique ne doit poser la deduplication SEULE, sinon
        // le compte ci-dessus resterait juste pendant qu'une fabrique perdrait le correlationId.
        assertThat(compte(configuration, "setRecordInterceptor(idempotentRecordInterceptor)"))
                .as("cette fabrique pose la deduplication sans la correlation")
                .isZero();
    }

    @Test
    @DisplayName("la publication depuis l'outbox porte aussi le correlationId")
    void theOutboxPublicationCarriesTheCorrelationId() throws Exception {
        // La publication est le seul moment de la vie d'un evenement ou aucun record n'est
        // consomme : l'intercepteur ne s'y applique pas, et sans ce code les lignes
        // « publie <Type> eventId=... » ne porteraient que l'identifiant d'EXECUTION.
        // Mesure avant correction : 40 lignes avec traceId et sans correlationId, toutes sur
        // le thread `outbox-N`.
        String publisher = Files.readString(repositoryRoot().resolve(
                "common-kafka/src/main/java/com/formation/eda/kafka/outbox"
                        + "/TransactionalOutboxRowPublisher.java"), StandardCharsets.UTF_8);
        assertThat(compte(publisher, "MDC.put(CorrelationIdRecordInterceptor.MDC_KEY"))
                .as("la publication ne pose pas le correlationId")
                .isEqualTo(1);
        // WHY exiger le `finally` et non seulement le `remove` : ce thread publie des milliers de
        // lignes a la suite, et une publication qui LEVE — le cas normal d'une ligne en echec —
        // laisserait sinon le correlationId de la ligne fautive sur toutes les suivantes.
        assertThat(publisher.replace("\r\n", "\n"))
                .as("le nettoyage doit survivre a une publication en echec")
                .contains("} finally {")
                .contains("MDC.remove(CorrelationIdRecordInterceptor.MDC_KEY);");
    }

    private static long compte(String source, String aiguille) {
        return source.lines()
                .map(String::strip)
                .filter(line -> !line.startsWith("//") && !line.startsWith("*")
                        && !line.startsWith("/*"))
                .filter(line -> line.contains(aiguille))
                .count();
    }
}
