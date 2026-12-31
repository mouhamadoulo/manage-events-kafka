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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lecture des trois declarations paralleles de la topologie de topics : les deux scripts
 * d'amorcage et le tableau de {@code CLAUDE.md} §2.
 *
 * <p>WHY une classe a part. Deux tests s'appuient dessus — {@link TopicPartitionCoherenceTest}
 * (P12-T1) pour le nombre de partitions, {@link TopicCleanupPolicyCoherenceTest} (P12-T2) pour la
 * politique de nettoyage — et leur faire recopier chacun ses motifs reconstruirait exactement le
 * defaut qu'ils surveillent : une declaration parallele de plus. Les motifs vivent donc ici, en un
 * seul exemplaire.
 *
 * <p><b>Les commentaires sont retires avant toute analyse.</b> Les deux scripts expliquent chaque
 * reglage juste au-dessus de lui ; l'un ecrit litteralement « 3 partitions, comme les topics
 * metier », et depuis P12-T2 ils citent tous deux {@code min.cleanable.dirty.ratio} dans leur
 * prose. Un controle qui chercherait ces chaines dans le texte brut serait satisfait par la
 * documentation du reglage qu'il croit verifier — le piege paye en P11-T3 puis en P11-T4.
 */
final class BootstrapScripts {

    static final String SHELL = "infra/topics/create-topics.sh";
    static final String POWERSHELL = "infra/topics/create-topics.ps1";

    /**
     * Plancher de topics trouves dans un script.
     *
     * <p>WHY : un parseur qui ne reconnait plus la forme des appels rend une table vide, et toute
     * comparaison d'ensembles vides est vraie. C'est le defaut de {@code containsAll} sur un
     * ensemble vide, deja paye en P6-T5, et celui de la constante {@code LISTENED_STAGES} de la
     * phase 7 : un garde-fou qui ne regarde rien se presente comme un garde-fou qui passe. Il a
     * servi des la premiere execution de P12-T1 — le motif PowerShell ignorait les guillemets
     * doubles, donc ne voyait que 9 topics sur 21, et les deux tables tronquees de la meme facon
     * etaient egales.
     */
    static final int MINIMUM_TOPICS = 20;

    // create_topic "shop.order.events.v1"     3 delete "${SEVEN_DAYS}"
    // create_topic "shop.inventory.state.v1"  3 compact
    private static final Pattern SHELL_CALL = Pattern.compile(
            "create_topic\\s+\"([^\"]+)\"\\s+(\\d+)\\s+(\\w+)(?:\\s+\"?\\$\\{?(\\w+)\\}?\"?)?");

    // New-KafkaTopic 'shop.order.events.v1'   3 'delete' $SevenDays
    // New-KafkaTopic "$base.retry-1"          3 'delete' $SevenDays
    //
    // Les deux formes de guillemets comptent : les topics derives sont en guillemets DOUBLES cote
    // PowerShell, puisqu'il faut y interpoler $base.
    private static final Pattern POWERSHELL_CALL = Pattern.compile(
            "New-KafkaTopic\\s+['\"]([^'\"]+)['\"]\\s+(\\d+)\\s+'(\\w+)'(?:\\s+\\$(\\w+))?");

    // | `shop.order.events.v1` | `orderId` | 3 | delete (7j) |
    // |            nom         |   cle     | p |  nettoyage  |
    private static final Pattern DOC_ROW = Pattern.compile(
            "^\\|\\s*`([^`]+)`\\s*\\|[^|]*\\|\\s*(\\d+)\\s*\\|([^|]*)\\|");

    private BootstrapScripts() {
    }

    /**
     * Un appel de creation, tel qu'un script le declare.
     *
     * @param partitions       le deuxieme argument
     * @param cleanupPolicy    {@code delete} ou {@code compact}
     * @param retentionSymbol  le nom de la variable de retention, normalise pour que
     *                         {@code SEVEN_DAYS} (bash) et {@code SevenDays} (PowerShell) se
     *                         comparent ; {@code null} quand l'appel n'en passe aucune
     */
    record Declaration(int partitions, String cleanupPolicy, String retentionSymbol) {
    }

    /** Les appels du script bash, boucle des topics derives deroulee. */
    static Map<String, Declaration> shell() throws IOException {
        return declaredIn(SHELL, SHELL_CALL, "for base in ", ";");
    }

    /** Les appels du script PowerShell, boucle des topics derives deroulee. */
    static Map<String, Declaration> powershell() throws IOException {
        return declaredIn(POWERSHELL, POWERSHELL_CALL, "foreach ($base in @(", ")");
    }

    /**
     * Lit les appels de creation d'un script, en deroulant la boucle des topics derives.
     *
     * <p>Les etages {@code .retry-n} et les {@code .dlt} ne sont pas ecrits en toutes lettres :
     * les deux scripts bouclent sur les quatre topics de la saga. Le parseur doit donc faire la
     * meme chose, sinon il ne voit que 9 topics sur 21.
     */
    private static Map<String, Declaration> declaredIn(
            String relative, Pattern call, String loopPrefix, String loopSuffix)
            throws IOException {

        String script = readWithoutComments(relative);
        List<String> loopBases = loopBases(script, loopPrefix, loopSuffix);

        Map<String, Declaration> topics = new LinkedHashMap<>();
        Matcher m = call.matcher(script);
        while (m.find()) {
            String name = m.group(1);
            Declaration declaration = new Declaration(
                    Integer.parseInt(m.group(2)), m.group(3), normalizeSymbol(m.group(4)));
            if (name.contains("${base}") || name.contains("$base")) {
                String suffix = name.replace("${base}", "").replace("$base", "");
                for (String base : loopBases) {
                    topics.put(base + suffix, declaration);
                }
            } else {
                topics.put(name, declaration);
            }
        }
        return topics;
    }

    /** {@code SEVEN_DAYS} et {@code SevenDays} designent la meme duree dans les deux scripts. */
    private static String normalizeSymbol(String symbol) {
        return symbol == null ? null : symbol.replace("_", "").toLowerCase(java.util.Locale.ROOT);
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
    static Map<String, Declaration> documented() throws IOException {
        String claudeMd = Files.readString(repositoryRoot().resolve("CLAUDE.md"),
                StandardCharsets.UTF_8);
        Map<String, Declaration> rows = new LinkedHashMap<>();
        for (String line : claudeMd.split("\\R", -1)) {
            Matcher m = DOC_ROW.matcher(line.trim());
            if (m.find()) {
                rows.put(m.group(1), new Declaration(
                        Integer.parseInt(m.group(2)), documentedPolicy(m.group(3)), null));
            }
        }
        return rows;
    }

    /**
     * La prose brute de la cellule « Nettoyage », par topic du tableau.
     *
     * <p>WHY la prose et non le mot-cle : l'etiquette est ce qui a ete faux pendant quatre
     * phases. Le tableau annoncait « event store » en face d'un {@code compact}, ce qui decrit
     * deux choses incompatibles — un journal garde tous ses evenements, la compaction n'en garde
     * qu'un par cle. Personne ne l'a paye parce que le topic est vide ; un garde-fou sur le
     * mot-cle seul laisserait l'etiquette revenir.
     */
    static Map<String, String> documentedCells() throws IOException {
        String claudeMd = Files.readString(repositoryRoot().resolve("CLAUDE.md"),
                StandardCharsets.UTF_8);
        Map<String, String> cells = new LinkedHashMap<>();
        for (String line : claudeMd.split("\\R", -1)) {
            Matcher m = DOC_ROW.matcher(line.trim());
            if (m.find()) {
                cells.put(m.group(1), m.group(3).trim());
            }
        }
        return cells;
    }

    /**
     * Les noms de reglages {@code --config} que la fonction de creation pose pour une politique.
     *
     * <p>Lit les lignes qui suivent immediatement la condition sur la politique, commentaires
     * retires. Une recherche dans le fichier entier serait satisfaite par la branche de l'autre
     * politique — et, avant le nettoyage des commentaires, par la prose qui explique le reglage.
     */
    static List<String> configKeysForPolicy(String relative, String policy) throws IOException {
        String[] lines = readWithoutComments(relative).split("\n", -1);
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < lines.length; i++) {
            boolean condition = lines[i].contains("if") && lines[i].contains(policy);
            if (!condition) {
                continue;
            }
            for (int j = i + 1; j < Math.min(i + 4, lines.length); j++) {
                Matcher m = Pattern.compile("([a-z.]+)=").matcher(lines[j]);
                while (m.find()) {
                    keys.add(m.group(1));
                }
            }
        }
        return keys;
    }

    /**
     * La politique annoncee par la cellule « Nettoyage » du tableau.
     *
     * <p>La cellule est de la prose : {@code delete (7j)}, {@code **compact** (event store)}. On
     * n'en retient que le mot-cle, et {@code null} si elle n'en contient aucun — ce qui fait
     * echouer la comparaison plutot que de la rendre vraie par defaut.
     */
    private static String documentedPolicy(String cell) {
        boolean compact = cell.contains("compact");
        boolean delete = cell.contains("delete");
        if (compact == delete) {
            return null;
        }
        return compact ? "compact" : "delete";
    }

    /**
     * La ligne du tableau qui couvre ce topic, ou {@code null}.
     *
     * <p>Un nom exact l'emporte sur un motif : {@code shop.order.events.v1} a sa propre ligne, et
     * {@code shop.<x>.events.v1.retry-<n>} ne doit pas la recouvrir.
     */
    static Declaration matchDocumented(Map<String, Declaration> documented, String name) {
        Declaration exact = documented.get(name);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, Declaration> row : documented.entrySet()) {
            if (name.matches(patternToRegex(row.getKey()))) {
                return row.getValue();
            }
        }
        return null;
    }

    static String patternToRegex(String pattern) {
        return Pattern.quote(pattern)
                .replace("<x>", "\\E[a-z]+\\Q")
                .replace("<n>", "\\E\\d+\\Q");
    }

    /** Lit un script en retirant ce qui suit un {@code #}. */
    static String readWithoutComments(String relative) throws IOException {
        String raw = Files.readString(repositoryRoot().resolve(relative), StandardCharsets.UTF_8);
        StringBuilder stripped = new StringBuilder();
        for (String line : raw.split("\\R", -1)) {
            int hash = line.indexOf('#');
            stripped.append(hash < 0 ? line : line.substring(0, hash)).append('\n');
        }
        return stripped.toString();
    }

    static Path repositoryRoot() {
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
