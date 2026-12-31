package com.formation.eda.kafka.topics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le nombre de partitions est declare a TROIS endroits, et ce test est ce qui les tient ensemble
 * (P12-T1, {@code docs/adr/ADR-006-dimensionnement-partitions.md}).
 *
 * <p><b>Pourquoi ce test existe.</b> Rien dans le code ne lit le nombre de partitions d'un topic :
 * il est pose une seule fois, au {@code --create}, par un script d'amorcage. Il vit donc dans
 * {@code infra/topics/create-topics.sh}, dans {@code infra/topics/create-topics.ps1} et dans le
 * tableau des topics de {@code CLAUDE.md} §2 — trois declarations paralleles, qu'aucune
 * compilation ne confronte. Elles ont deja diverge : {@code shop.fraud.events.v1} a existe dans le
 * script bash seul pendant quatre taches, et comme §3 fait lancer les commandes en PowerShell, un
 * poste amorce par l'autre script n'aurait pas eu le topic — la premiere alerte de fraude aurait
 * echoue a la publication, {@code auto.create.topics.enable} etant a {@code false}, quatre taches
 * apres la cause. Les deux scripts « marchent » tous les deux ; seul celui qu'on ne lance pas est
 * incomplet.
 *
 * <p><b>Et pourquoi il fige les chiffres.</b> ADR-006 decide que 3 ne bougera pas : augmenter le
 * nombre de partitions d'un topic cle par agregat deplace la moitie des cles au mieux (mesure :
 * 50 % a 3 -> 6, 75 % a 3 -> 4 et 3 -> 12), donc casse l'ordre par agregat, seule garantie d'ordre
 * de Kafka. Le chiffre doit donc etre penible a changer : le modifier casse ce test, ce qui oblige
 * a rouvrir l'ADR.
 *
 * <p><b>Les commentaires sont retires avant toute analyse.</b> Les deux scripts expliquent chaque
 * reglage juste au-dessus de lui, et l'un d'eux contient litteralement « 3 partitions, comme les
 * topics metier » dans un commentaire : un controle qui chercherait un chiffre dans le texte brut
 * serait satisfait par la documentation du reglage qu'il croit verifier. C'est le piege paye en
 * P11-T3 puis en P11-T4, chaque fois dans l'autre sens.
 */
@DisplayName("le nombre de partitions, garde sur ses trois declarations")
class TopicPartitionCoherenceTest {

    /**
     * Plancher de topics trouves dans un script.
     *
     * <p>WHY : un parseur qui ne reconnait plus la forme des appels rend une table vide, et toute
     * comparaison d'ensembles vides est vraie. C'est le defaut de {@code containsAll} sur un
     * ensemble vide, deja paye en P6-T5, et celui de la constante {@code LISTENED_STAGES} de la
     * phase 7 : un garde-fou qui ne regarde rien se presente comme un garde-fou qui passe.
     */
    private static final int MINIMUM_TOPICS = 20;

    /**
     * Topics que le tableau de CLAUDE.md ne documente volontairement pas.
     *
     * <p>Ce sont les bancs de mesure des phases 7, qui ne portent aucun evenement metier et dont
     * le nombre de partitions repond a une contrainte d'experience et non de dimensionnement
     * ({@code shop.lab.transactions.v1} a 1 partition pour que P7-T4 puisse designer un LSO sans
     * ambiguite). La liste est explicite, et un test verifie qu'on ne peut y glisser qu'un
     * {@code shop.lab.*} : une exception qui s'elargit en silence est le debut d'une divergence.
     */
    private static final Set<String> UNDOCUMENTED_LAB_TOPICS =
            Set.of("shop.lab.transactions.v1", "shop.lab.throughput.v1");

    // create_topic "shop.order.events.v1"     3 delete "${SEVEN_DAYS}"
    private static final Pattern SHELL_CALL =
            Pattern.compile("create_topic\\s+\"([^\"]+)\"\\s+(\\d+)\\s+(\\w+)");

    // New-KafkaTopic 'shop.order.events.v1'   3 'delete' $SevenDays
    // New-KafkaTopic "$base.retry-1"          3 'delete' $SevenDays
    //
    // Les deux formes de guillemets comptent, et c'est le PLANCHER qui l'a appris : les topics
    // derives sont en guillemets DOUBLES cote PowerShell, puisqu'il faut y interpoler $base.
    // Un motif limite aux apostrophes trouvait 9 topics sur 21 et comparait deux tables
    // tronquees de la meme facon — donc egales, donc vertes, sans les etages de retry.
    private static final Pattern POWERSHELL_CALL =
            Pattern.compile("New-KafkaTopic\\s+['\"]([^'\"]+)['\"]\\s+(\\d+)\\s+'(\\w+)'");

    // | `shop.order.events.v1` | `orderId` | 3 | delete (7j) |
    private static final Pattern DOC_ROW =
            Pattern.compile("^\\|\\s*`([^`]+)`\\s*\\|[^|]*\\|\\s*(\\d+)\\s*\\|");

    @Test
    @DisplayName("les deux scripts d'amorcage declarent exactement les memes topics")
    void bothBootstrapScriptsDeclareTheSameTopics() throws Exception {
        Map<String, Integer> shell = partitionsDeclaredIn("infra/topics/create-topics.sh",
                SHELL_CALL, "for base in ", ";");
        Map<String, Integer> powershell = partitionsDeclaredIn("infra/topics/create-topics.ps1",
                POWERSHELL_CALL, "foreach ($base in @(", ")");

        assertThat(shell).as("topics lus dans create-topics.sh")
                .hasSizeGreaterThanOrEqualTo(MINIMUM_TOPICS);
        assertThat(powershell).as("topics lus dans create-topics.ps1")
                .hasSizeGreaterThanOrEqualTo(MINIMUM_TOPICS);

        // containsExactlyInAnyOrderEntriesOf, et non containsAllEntriesOf : les DEUX sens
        // comptent. Un topic present d'un seul cote est le defaut constate, et un nombre de
        // partitions qui differe serait pire — les deux scripts reussiraient, et le poste
        // n'aurait pas la meme topologie selon le shell de celui qui l'a amorce.
        assertThat(shell).as("create-topics.sh et create-topics.ps1 doivent decrire la meme "
                        + "topologie : §3 fait lancer les commandes en PowerShell, mais le script "
                        + "bash est celui que l'on lit")
                .containsExactlyInAnyOrderEntriesOf(powershell);
    }

    @Test
    @DisplayName("chaque topic cree est documente dans CLAUDE.md avec le meme nombre")
    void everyCreatedTopicIsDocumentedWithTheSameCount() throws Exception {
        Map<String, Integer> created = partitionsDeclaredIn("infra/topics/create-topics.sh",
                SHELL_CALL, "for base in ", ";");
        Map<String, Integer> documented = documentedPartitions();

        assertThat(documented).as("lignes du tableau des topics de CLAUDE.md §2")
                .hasSizeGreaterThanOrEqualTo(7);

        List<String> missing = new ArrayList<>();
        List<String> disagreeing = new ArrayList<>();
        for (Map.Entry<String, Integer> topic : created.entrySet()) {
            if (UNDOCUMENTED_LAB_TOPICS.contains(topic.getKey())) {
                continue;
            }
            Integer expected = matchDocumentedPattern(documented, topic.getKey());
            if (expected == null) {
                missing.add(topic.getKey());
            } else if (!expected.equals(topic.getValue())) {
                disagreeing.add("%s : script %d, CLAUDE.md %d"
                        .formatted(topic.getKey(), topic.getValue(), expected));
            }
        }

        assertThat(missing).as("topics crees par le script et absents du tableau de CLAUDE.md §2")
                .isEmpty();
        assertThat(disagreeing).as("desaccords sur le nombre de partitions").isEmpty();
    }

    @Test
    @DisplayName("le tableau ne documente pas un topic que plus personne ne cree")
    void theTableDoesNotDocumentATopicNobodyCreates() throws Exception {
        Map<String, Integer> created = partitionsDeclaredIn("infra/topics/create-topics.sh",
                SHELL_CALL, "for base in ", ";");
        Map<String, Integer> documented = documentedPartitions();

        List<String> orphans = new ArrayList<>();
        for (String pattern : documented.keySet()) {
            boolean matched = created.keySet().stream()
                    .anyMatch(name -> name.matches(patternToRegex(pattern)));
            if (!matched) {
                orphans.add(pattern);
            }
        }
        assertThat(orphans).as("lignes du tableau qui ne correspondent a aucun topic cree")
                .isEmpty();
    }

    @Test
    @DisplayName("les topics metier ont 3 partitions, les DLT en ont 1")
    void businessTopicsHaveThreePartitionsAndDeadLetterTopicsOne() throws Exception {
        Map<String, Integer> created = partitionsDeclaredIn("infra/topics/create-topics.sh",
                SHELL_CALL, "for base in ", ";");

        List<String> wrong = new ArrayList<>();
        int business = 0;
        int deadLetter = 0;
        for (Map.Entry<String, Integer> topic : created.entrySet()) {
            String name = topic.getKey();
            int partitions = topic.getValue();
            if (UNDOCUMENTED_LAB_TOPICS.contains(name)) {
                continue;
            }
            if (name.endsWith(".dlt")) {
                deadLetter++;
                // 1 partition : une DLT n'est pas un chemin de debit mais un chemin de lecture
                // humaine, et une seule partition y rend l'ordre d'arrivee total donc lisible.
                if (partitions != 1) {
                    wrong.add(name + " : " + partitions + " au lieu de 1");
                }
            } else {
                business++;
                if (partitions != 3) {
                    wrong.add(name + " : " + partitions + " au lieu de 3");
                }
            }
        }

        assertThat(business).as("topics metier trouves").isGreaterThanOrEqualTo(7);
        assertThat(deadLetter).as("DLT trouvees").isGreaterThanOrEqualTo(4);
        assertThat(wrong).as("ADR-006 fixe 3 partitions par topic metier et 1 par DLT ; changer "
                        + "ces chiffres demande de rouvrir l'ADR, parce qu'augmenter deplace au "
                        + "mieux la moitie des cles et casse l'ordre par agregat")
                .isEmpty();
    }

    @Test
    @DisplayName("l'exception de documentation ne couvre que les topics de laboratoire")
    void theDocumentationExemptionCoversLaboratoryTopicsOnly() {
        // Sans ce test, ajouter un topic metier a UNDOCUMENTED_LAB_TOPICS ferait passer les
        // deux tests precedents sans qu'une ligne de documentation ne soit ecrite. Une liste
        // d'exceptions est un trou ; ce qui la rend sure est de dire ce qu'elle a le droit de
        // contenir.
        assertThat(UNDOCUMENTED_LAB_TOPICS)
                .as("seuls les bancs de mesure echappent au tableau des topics")
                .isNotEmpty()
                .allMatch(name -> name.startsWith("shop.lab."));
    }

    /**
     * Lit les appels de creation d'un script, en deroulant la boucle des topics derives.
     *
     * <p>Les etages {@code .retry-n} et les {@code .dlt} ne sont pas ecrits en toutes lettres :
     * les deux scripts bouclent sur les quatre topics de la saga. Le parseur doit donc faire la
     * meme chose, sinon il ne voit que 9 topics sur 21 — et le plancher est la pour que ce cas
     * echoue au lieu de passer.
     */
    private static Map<String, Integer> partitionsDeclaredIn(
            String relative, Pattern call, String loopPrefix, String loopSuffix)
            throws IOException {

        String script = readWithoutComments(relative);
        List<String> loopBases = loopBases(script, loopPrefix, loopSuffix);

        Map<String, Integer> topics = new LinkedHashMap<>();
        Matcher m = call.matcher(script);
        while (m.find()) {
            String name = m.group(1);
            int partitions = Integer.parseInt(m.group(2));
            if (name.contains("${base}") || name.contains("$base")) {
                String suffix = name.replace("${base}", "").replace("$base", "");
                for (String base : loopBases) {
                    topics.put(base + suffix, partitions);
                }
            } else {
                topics.put(name, partitions);
            }
        }
        return topics;
    }

    /** Les quatre topics de la saga, lus dans l'en-tete de la boucle du script. */
    private static List<String> loopBases(String script, String prefix, String suffix) {
        int start = script.indexOf(prefix);
        if (start < 0) {
            return List.of();
        }
        int from = start + prefix.length();
        int end = script.indexOf(suffix, from);
        String body = end < 0 ? script.substring(from) : script.substring(from, end);
        List<String> bases = new ArrayList<>();
        Matcher m = Pattern.compile("[\\w.-]*shop\\.[\\w.-]+").matcher(body);
        while (m.find()) {
            bases.add(m.group());
        }
        return bases;
    }

    /** Le tableau de CLAUDE.md §2, motifs compris ({@code shop.<x>.events.v1.dlt}). */
    private static Map<String, Integer> documentedPartitions() throws IOException {
        String claudeMd = Files.readString(repositoryRoot().resolve("CLAUDE.md"),
                StandardCharsets.UTF_8);
        Map<String, Integer> rows = new LinkedHashMap<>();
        for (String line : claudeMd.split("\\R", -1)) {
            Matcher m = DOC_ROW.matcher(line.trim());
            if (m.find()) {
                rows.put(m.group(1), Integer.parseInt(m.group(2)));
            }
        }
        return rows;
    }

    private static Integer matchDocumentedPattern(Map<String, Integer> documented, String name) {
        // Un nom exact l'emporte sur un motif : shop.order.events.v1 a sa propre ligne, et
        // shop.<x>.events.v1.retry-<n> ne doit pas la recouvrir.
        Integer exact = documented.get(name);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, Integer> row : documented.entrySet()) {
            if (name.matches(patternToRegex(row.getKey()))) {
                return row.getValue();
            }
        }
        return null;
    }

    private static String patternToRegex(String pattern) {
        return Pattern.quote(pattern)
                .replace("<x>", "\\E[a-z]+\\Q")
                .replace("<n>", "\\E\\d+\\Q");
    }

    /**
     * Lit un script en retirant ce qui suit un {@code #}.
     *
     * <p>Les deux scripts d'amorcage sont commentes ligne a ligne, et l'un d'eux ecrit
     * « 3 partitions, comme les topics metier » dans un commentaire : sans ce nettoyage, un
     * controle qui cherche un chiffre serait satisfait par la prose qui l'explique.
     */
    private static String readWithoutComments(String relative) throws IOException {
        String raw = Files.readString(repositoryRoot().resolve(relative), StandardCharsets.UTF_8);
        StringBuilder stripped = new StringBuilder();
        for (String line : raw.split("\\R", -1)) {
            int hash = line.indexOf('#');
            stripped.append(hash < 0 ? line : line.substring(0, hash)).append('\n');
        }
        return stripped.toString();
    }

    private static Path repositoryRoot() {
        Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("pom.xml"))
                    && Files.isDirectory(current.resolve("infra"))
                    && Files.isRegularFile(current.resolve("CLAUDE.md"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("racine du depot introuvable depuis "
                + System.getProperty("user.dir"));
    }
}
