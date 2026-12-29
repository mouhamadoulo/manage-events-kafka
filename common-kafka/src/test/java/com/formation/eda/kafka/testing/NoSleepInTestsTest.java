package com.formation.eda.kafka.testing;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Aucun test du depot ne dort (P10-T4).
 *
 * <p><b>Pourquoi un garde-fou, et pas une simple relecture.</b> Une attente par duree fixe ne
 * casse rien : elle rend le test <b>vert pour la mauvaise raison</b>, et le defaut ne se voit pas
 * dans un diff. Les deux {@code Thread.sleep} trouves en P10-T4 tenaient un verrou de base pendant
 * 600 ms en esperant que l'autre transaction arrive dans cette fenetre. Mesure faite : avec le
 * sleep, le test passait <b>aussi</b> quand la seconde transaction arrivait apres le commit, donc
 * sans jamais avoir attendu quoi que ce soit — la premisse du test n'etait pas verifiee, et aucune
 * duree ne peut la verifier, puisqu'une duree mesure la machine et non le verrou.
 *
 * <p><b>Ce que ce test fait, et ne fait pas.</b> Il derive sa liste des <b>fichiers</b> presents
 * sous {@code <module>/src/test/java}, et non d'une liste tenue a la main : un module ajoute demain est
 * couvert sans qu'une ligne ne change ici. Il ne juge pas la pertinence d'une attente — il
 * interdit la seule forme qui ne peut jamais etre juste.
 *
 * <p><b>Le piege de ce genre de garde-fou</b>, deja paye deux fois dans ce depot (la constante
 * {@code LISTENED_STAGES}, puis {@code SchemaCoherenceTest}) : un controle qui ne trouve aucun
 * fichier passe, et se presente comme une verification. D'ou le plancher de fichiers explores,
 * qui fait de « je n'ai rien trouve » un echec et non un succes.
 *
 * <p>Le motif interdit est <b>construit</b> plutot qu'ecrit : sans cela, ce fichier contiendrait
 * lui-meme le texte qu'il interdit, et devrait s'exclure de son propre controle — un trou par
 * lequel les sleeps reviendraient.
 */
@DisplayName("aucun test ne dort")
class NoSleepInTestsTest {

    /** Dessous duquel « aucun sleep trouve » veut dire « aucun fichier lu ». */
    private static final int MINIMUM_TEST_FILES = 60;

    private static final List<String> FORBIDDEN = List.of(
            "Thread" + ".sleep(",
            "TimeUnit.SECONDS" + ".sleep(",
            "TimeUnit.MILLISECONDS" + ".sleep(");

    @Test
    @DisplayName("aucun fichier de test n'appelle sleep")
    void nosleepAnywhereInTheTestSources() throws IOException {
        List<Path> files = testSources();

        assertThat(files)
                .as("plancher de fichiers explores : sans lui, un chemin faux rendrait ce test vert")
                .hasSizeGreaterThan(MINIMUM_TEST_FILES);

        List<String> offenders = new ArrayList<>();
        for (Path file : files) {
            String source = withoutComments(Files.readString(file, StandardCharsets.UTF_8));
            for (String forbidden : FORBIDDEN) {
                if (source.contains(forbidden)) {
                    offenders.add(repositoryRoot().relativize(file) + " : " + forbidden);
                }
            }
        }

        assertThat(offenders)
                .as("une attente par duree rend le test vert pour la mauvaise raison ; attendre "
                        + "le FAIT cherche (Awaitility sur une condition observable)")
                .isEmpty();
    }

    @Test
    @DisplayName("Awaitility est bien ce qui remplace l'attente, et il est reellement utilise")
    void awaitilityIsUsed() throws IOException {
        long usingAwaitility = testSources().stream()
                .filter(NoSleepInTestsTest::usesAwaitility)
                .count();

        // WHY cette seconde assertion : interdire une forme sans en exiger une autre laisserait la
        // reponse « on enleve l'attente et on croise les doigts », qui est pire — un test qui
        // n'attend rien echoue au hasard au lieu de passer au hasard.
        assertThat(usingAwaitility)
                .as("des classes de test doivent attendre par Awaitility")
                .isGreaterThanOrEqualTo(5);
    }

    /**
     * Le source prive de ses commentaires.
     *
     * <p><b>WHY.</b> La premiere version de ce garde-fou a signale... le commentaire qui explique
     * pourquoi les sleeps ont ete retires. Un controle qui interdit d'ecrire <i>au sujet</i> de ce
     * qu'il interdit est intenable : on le contourne en ne documentant plus rien, ce qui est
     * exactement l'inverse du but. Ce qui est interdit est l'<b>appel</b>.
     */
    private static String withoutComments(String source) {
        return source
                .replaceAll("(?s)/\\*.*?\\*/", "")
                .replaceAll("(?m)//.*$", "");
    }

    private static boolean usesAwaitility(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8).contains("org.awaitility");
        }
        catch (IOException unreadable) {
            throw new IllegalStateException(unreadable);
        }
    }

    /** Tous les {@code .java} sous le {@code src/test/java} de chaque module. */
    private static List<Path> testSources() throws IOException {
        Path root = repositoryRoot();
        try (Stream<Path> modules = Files.list(root)) {
            List<Path> files = new ArrayList<>();
            for (Path module : modules.filter(Files::isDirectory).toList()) {
                Path tests = module.resolve("src/test/java");
                if (!Files.isDirectory(tests)) {
                    continue;
                }
                try (Stream<Path> walk = Files.walk(tests)) {
                    walk.filter(path -> path.toString().endsWith(".java")).forEach(files::add);
                }
            }
            return files;
        }
    }

    /**
     * La racine du depot, trouvee en remontant jusqu'au pom qui declare des modules.
     *
     * <p>Maven place {@code user.dir} sur le repertoire du module courant, jamais sur la racine :
     * la deduire par un {@code ../} fige rendrait ce test faux des qu'on le lance autrement.
     */
    private static Path repositoryRoot() {
        Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            Path pom = current.resolve("pom.xml");
            if (Files.isRegularFile(pom) && declaresModules(pom)) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("racine du depot introuvable depuis "
                + System.getProperty("user.dir"));
    }

    private static boolean declaresModules(Path pom) {
        try {
            return Files.readString(pom, StandardCharsets.UTF_8).contains("<modules>");
        }
        catch (IOException unreadable) {
            return false;
        }
    }
}
