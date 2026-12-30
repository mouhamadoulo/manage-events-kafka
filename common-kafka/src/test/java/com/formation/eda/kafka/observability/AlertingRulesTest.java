package com.formation.eda.kafka.observability;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Les regles d'alerte, gardees sur les FICHIERS (P11-T3).
 *
 * <p><b>Ce que ce test ne fait pas, et pourquoi.</b> La logique des regles — quand une alerte
 * part, quand elle ne part pas — est verifiee par {@code promtool test rules}, dont c'est le
 * metier, sur {@code infra/prometheus/rules/eda_test.yml} :
 *
 * <pre>{@code
 * docker exec prometheus promtool test rules /etc/prometheus/rules/eda_test.yml
 * }</pre>
 *
 * <p>Ce test-ci garde ce que promtool ne peut pas voir : qu'une regle ajoutee demain ait bien un
 * cas de test, et que la forme de la requete de lag reste celle que la mesure impose. Les deux
 * sont des defauts qui ne provoquent aucune erreur — une regle sans test passe, une requete mal
 * agregee alerte simplement au mauvais moment.
 */
@DisplayName("les regles d'alerte")
public class AlertingRulesTest {

    /**
     * Plancher d'alertes trouvees.
     *
     * <p>WHY : un chemin faux rendrait la boucle vide, donc le test vert — le defaut de la
     * constante {@code LISTENED_STAGES} de la phase 7, paye deja deux fois dans ce depot.
     */
    private static final int MINIMUM_ALERTS = 3;

    @Test
    @DisplayName("chaque alerte a un cas de test promtool")
    void everyAlertHasAUnitTest() throws Exception {
        Set<String> declared = alertNames();
        assertThat(declared).hasSizeGreaterThanOrEqualTo(MINIMUM_ALERTS);

        String tests = read("infra/prometheus/rules/eda_test.yml");
        List<String> untested = new ArrayList<>();
        for (String alert : declared) {
            if (!tests.contains("alertname: " + alert)) {
                untested.add(alert);
            }
        }
        // Une regle sans test n'echoue nulle part : elle part au mauvais moment, ou ne part
        // jamais, et c'est l'incident suivant qui l'apprend. Le cout d'un cas promtool est de
        // dix lignes ; celui d'une alerte muette est un incident vu par quelqu'un d'autre.
        assertThat(untested).as("alertes declarees sans aucun cas de test").isEmpty();

        // Et le sens inverse, pour que le fichier de tests ne garde pas des regles disparues.
        Set<String> tested = new LinkedHashSet<>();
        Matcher m = Pattern.compile("alertname: (\\w+)").matcher(tests);
        while (m.find()) {
            tested.add(m.group(1));
        }
        assertThat(tested).as("cas de test visant une alerte qui n'existe plus")
                .allMatch(declared::contains);
    }

    @Test
    @DisplayName("la regle de lag ecarte l'orthographe en double du topic")
    void theLagRuleFiltersTheDuplicateTopicSpelling() throws Exception {
        String expr = expressionOf("EdaConsumerLagHigh");

        // Chaque serie de lag existe en double (54 lignes pour 27 series, mesure de P11-T2) :
        // sans ce filtre, un seul retard produit DEUX alertes, donc deux groupes Alertmanager.
        assertThat(expr).as("le filtre sur le point est ce qui evite la double alerte")
                .contains("topic=~");
        // Et l'agregation doit garder le topic. C'est elle, et non `max`, qui empeche les deux
        // orthographes de s'additionner : mesure en P11-T3, `sum by (service)` sans filtre rend
        // 120 pour un retard reel de 60, la ou toute agregation `by (..., topic)` rend 60.
        assertThat(expr).as("une agregation qui laisse tomber le topic additionne les doublons")
                .contains("by (service, topic)");
    }

    @Test
    @DisplayName("un service a l'arret n'eteint que SON alerte de lag")
    void theInhibitionIsScopedToTheService() throws Exception {
        String alertmanager = read("infra/alertmanager/alertmanager.yml");

        assertThat(alertmanager).contains("alertname = \"EdaServiceDown\"");
        // WHY `equal` : sans cette ligne, un seul service a l'arret eteindrait l'alerte de lag
        // de TOUS les autres — l'inhibition ne demandant alors aucune etiquette commune. Verifie
        // en vrai sur Alertmanager v0.35.1 avec deux alertes synthetiques : celle du service
        // arrete ressort `suppressed`, celle d'un service temoin reste `active`.
        assertThat(alertmanager).as("une inhibition sans `equal` porte sur tout le monde")
                .contains("equal: [service]");
    }

    @Test
    @DisplayName("aucune alerte ne compte sur une metrique que les services n'exposent pas")
    void everyAlertUsesAMetricTheServicesActuallyExpose() throws Exception {
        // Les trois familles sur lesquelles reposent les regles, relevees sur
        // /actuator/prometheus et non devinees. WHY ce test : une regle qui nomme une metrique
        // inexistante est `inactive` pour toujours — l'etat exact d'une regle qui va bien.
        List<String> metrics = List.of(
                "kafka_consumer_fetch_manager_records_lag",
                "up",
                "eda_outbox_oldest_unpublished_age_seconds");
        String rules = read("infra/prometheus/rules/eda.yml");
        for (String alert : alertNames()) {
            String expr = expressionOf(alert);
            assertThat(metrics).as("%s : %s", alert, expr).anyMatch(expr::contains);
        }
        assertThat(rules).contains("rules:");
    }

    // ---------------------------------------------------------------- outils

    /** Les noms d'alerte, derives du fichier de regles et non recopies. */
    private static Set<String> alertNames() throws IOException {
        Set<String> names = new LinkedHashSet<>();
        Matcher m = Pattern.compile("- alert: (\\w+)").matcher(read("infra/prometheus/rules/eda.yml"));
        while (m.find()) {
            names.add(m.group(1));
        }
        return names;
    }

    /** L'expression d'une alerte, sans analyser le YAML. */
    private static String expressionOf(String alert) throws IOException {
        String rules = read("infra/prometheus/rules/eda.yml");
        int start = rules.indexOf("- alert: " + alert);
        assertThat(start).as("alerte %s introuvable", alert).isNotNegative();
        Matcher m = Pattern.compile("expr: (.+)").matcher(rules.substring(start));
        assertThat(m.find()).as("alerte %s sans expression", alert).isTrue();
        return m.group(1).strip();
    }

    /**
     * Le contenu d'un fichier YAML, <b>commentaires retires</b>.
     *
     * <p>WHY, et ce n'est pas une precaution de style : la premiere version de ce test asserait
     * {@code contains("equal: [service]")} sur le fichier brut, et le sabotage qui retire cette
     * ligne de la configuration est passe <b>vert</b> — parce que le commentaire qui explique le
     * reglage contient la meme chaine. Le garde-fou gardait sa propre documentation. C'est le
     * piege deja paye en P10-T4, ou un controle interdisant {@code Thread.sleep} signalait le
     * commentaire expliquant pourquoi les sleeps avaient ete retires ; ici il joue a l'envers,
     * le commentaire <b>satisfaisant</b> l'assertion au lieu de la violer. Tout controle qui
     * cherche une chaine dans un fichier commente passe donc par ici.
     */
    private static String read(String relative) throws IOException {
        return withoutComments(
                Files.readString(repositoryRoot().resolve(relative), StandardCharsets.UTF_8));
    }

    /** Retire tout ce qui suit un {@code #} sur chaque ligne. Valable pour du YAML. */
    public static String withoutComments(String yaml) {
        StringBuilder stripped = new StringBuilder();
        for (String line : yaml.split("\\R", -1)) {
            int hash = line.indexOf('#');
            stripped.append(hash < 0 ? line : line.substring(0, hash)).append('\n');
        }
        return stripped.toString();
    }

    private static Path repositoryRoot() {
        Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            Path pom = current.resolve("pom.xml");
            if (Files.isRegularFile(pom) && Files.isDirectory(current.resolve("infra"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("racine du depot introuvable depuis "
                + System.getProperty("user.dir"));
    }
}
