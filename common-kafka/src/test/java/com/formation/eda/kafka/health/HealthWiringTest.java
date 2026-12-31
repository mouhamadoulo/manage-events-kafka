package com.formation.eda.kafka.health;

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
 * Garde-fous de la sante (P11-T6).
 *
 * <p>Les quatre faits verifies ici sont tous invisibles a la compilation, et trois d'entre eux
 * echouent <b>en silence</b> : un service qui n'importe pas la configuration repond simplement
 * {@code UP} en etant incapable de lire un evenement, et un statut {@code DEGRADED} absent de
 * {@code status.order} est ecarte de l'agregation sans un mot. Le quatrieme, lui, empeche le
 * demarrage — et c'est le seul qu'on remarquerait sans test.
 */
@DisplayName("le cablage de la sante")
class HealthWiringTest {

    @Test
    @DisplayName("les six services importent la configuration de sante")
    void everyServiceImportsTheHealthConfiguration() throws Exception {
        Path root = repositoryRoot();
        List<String> sans = new ArrayList<>();
        for (String module : serviceConfigurations().keySet()) {
            // La liste des services vient de serviceConfigurations(), donc du MEME endroit que
            // les garde-fous de P11-T1 et P11-T4 : un septieme service y apparaitra tout seul.
            Path sources = root.resolve(module).resolve("src/main/java");
            boolean importe = Files.walk(sources)
                    .filter(p -> p.getFileName().toString().endsWith("ServiceApplication.java"))
                    .anyMatch(p -> lire(p).contains("KafkaHealthConfiguration.class"));
            if (!importe) {
                sans.add(module);
            }
        }
        assertThat(sans).as("ces services n'ont aucun indicateur de sante Kafka").isEmpty();
    }

    @Test
    @DisplayName("DEGRADED est declare dans l'ordre des statuts, sinon il est ignore")
    void degradedIsDeclaredInTheStatusOrder() throws Exception {
        List<String> sans = new ArrayList<>();
        for (String module : serviceConfigurations().keySet()) {
            String yaml = withoutComments(configuration(module));
            if (!yaml.contains("order:") || !yaml.contains(DegradedStatus.CODE)) {
                sans.add(module);
            }
        }
        // Sans cette ligne, SimpleStatusAggregator ECARTE le statut de l'agregation (son
        // getAggregateStatus filtre sur l'appartenance a cette liste) : l'indicateur reste
        // visible dans le detail, le statut global ne bouge pas, et rien ne le signale.
        assertThat(sans).as("ces services ignoreraient un DEGRADED").isEmpty();
    }

    @Test
    @DisplayName("le broker est dans readiness et jamais dans liveness")
    void theBrokerIsReadinessOnly() throws Exception {
        List<String> horsReadiness = new ArrayList<>();
        List<String> dansLiveness = new ArrayList<>();
        for (String module : serviceConfigurations().keySet()) {
            String yaml = withoutComments(configuration(module));
            String readiness = bloc(yaml, "readiness:");
            String liveness = bloc(yaml, "liveness:");
            if (!readiness.contains("kafkaBroker")) {
                horsReadiness.add(module);
            }
            if (liveness.contains("kafkaBroker")) {
                dansLiveness.add(module);
            }
        }
        assertThat(horsReadiness).as("le broker injoignable n'y sortirait pas du service").isEmpty();
        // WHY c'est une assertion et non un detail : dans liveness, un broker mort ferait
        // redemarrer les N instances — ce qui ne ressuscite aucun broker, et les fait se jeter
        // ensemble dessus a son retour.
        assertThat(dansLiveness).as("un broker mort y ferait redemarrer le conteneur").isEmpty();
    }

    @Test
    @DisplayName("les sondes sont activees, sans quoi le service ne demarre pas")
    void probesAreEnabled() throws Exception {
        List<String> sans = new ArrayList<>();
        for (String module : serviceConfigurations().keySet()) {
            String yaml = withoutComments(configuration(module));
            // WHY le BLOC et non le fichier : `enabled: true` apparait ailleurs dans chaque
            // application.yml. La premiere version de ce test cherchait les deux chaines dans
            // le fichier entier, et le sabotage « probes.enabled: false » est passe au VERT —
            // l'aiguille etait satisfaite par une ligne voisine, exactement comme le garde-fou
            // de P11-T3 satisfait par son propre commentaire.
            if (!bloc(yaml, "probes:").contains("enabled: true")) {
                sans.add(module);
            }
        }
        // management.health.probes.enabled vaut false par defaut hors Kubernetes, donc
        // readinessState n'existe pas — et un groupe qui nomme un contributeur inexistant fait
        // ECHOUER le demarrage (validate-group-membership vaut true par defaut).
        assertThat(sans).as("ces services declarent un groupe sans son contributeur d'etat").isEmpty();
    }

    private static String configuration(String module) throws Exception {
        return Files.readString(repositoryRoot().resolve(module)
                .resolve("src/main/resources/application.yml"), StandardCharsets.UTF_8);
    }

    /** Le corps indente qui suit une clef, jusqu'a la prochaine ligne de meme indentation. */
    private static String bloc(String yaml, String clef) {
        String[] lignes = yaml.replace("\r\n", "\n").split("\n");
        StringBuilder corps = new StringBuilder();
        int indentation = -1;
        for (String ligne : lignes) {
            if (indentation >= 0) {
                int courante = ligne.length() - ligne.stripLeading().length();
                if (!ligne.isBlank() && courante <= indentation) {
                    break;
                }
                corps.append(ligne).append('\n');
            } else if (ligne.strip().equals(clef)) {
                indentation = ligne.length() - ligne.stripLeading().length();
            }
        }
        return corps.toString();
    }

    private static String lire(Path chemin) {
        try {
            return Files.readString(chemin, StandardCharsets.UTF_8);
        } catch (Exception echec) {
            throw new IllegalStateException(chemin.toString(), echec);
        }
    }
}
