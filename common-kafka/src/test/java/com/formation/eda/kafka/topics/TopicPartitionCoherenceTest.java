package com.formation.eda.kafka.topics;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.formation.eda.kafka.topics.BootstrapScripts.Declaration;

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
 * 50 % a 3 vers 6, 75 % a 3 vers 4 et 3 vers 12), donc casse l'ordre par agregat, seule garantie
 * d'ordre de Kafka. Le chiffre doit donc etre penible a changer : le modifier casse ce test, ce qui
 * oblige a rouvrir l'ADR.
 *
 * <p>La lecture des trois fichiers vit dans {@link BootstrapScripts}, que ce test partage avec
 * {@link TopicCleanupPolicyCoherenceTest} : recopier les motifs dans chacun serait une declaration
 * parallele de plus, c'est-a-dire le defaut meme qu'ils surveillent.
 */
@DisplayName("le nombre de partitions, garde sur ses trois declarations")
class TopicPartitionCoherenceTest {

    /**
     * Topics que le tableau de CLAUDE.md ne documente volontairement pas.
     *
     * <p>Ce sont les bancs de mesure de la phase 7, qui ne portent aucun evenement metier et dont
     * le nombre de partitions repond a une contrainte d'experience et non de dimensionnement
     * ({@code shop.lab.transactions.v1} a 1 partition pour que P7-T4 puisse designer un LSO sans
     * ambiguite). La liste est explicite, et un test verifie qu'on ne peut y glisser qu'un
     * {@code shop.lab.*} : une exception qui s'elargit en silence est le debut d'une divergence.
     */
    static final Set<String> UNDOCUMENTED_LAB_TOPICS =
            Set.of("shop.lab.transactions.v1", "shop.lab.throughput.v1");

    @Test
    @DisplayName("les deux scripts d'amorcage declarent exactement les memes topics")
    void bothBootstrapScriptsDeclareTheSameTopics() throws Exception {
        Map<String, Integer> shell = partitions(BootstrapScripts.shell());
        Map<String, Integer> powershell = partitions(BootstrapScripts.powershell());

        assertThat(shell).as("topics lus dans create-topics.sh")
                .hasSizeGreaterThanOrEqualTo(BootstrapScripts.MINIMUM_TOPICS);
        assertThat(powershell).as("topics lus dans create-topics.ps1")
                .hasSizeGreaterThanOrEqualTo(BootstrapScripts.MINIMUM_TOPICS);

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
        Map<String, Declaration> created = BootstrapScripts.shell();
        Map<String, Declaration> documented = BootstrapScripts.documented();

        assertThat(documented).as("lignes du tableau des topics de CLAUDE.md §2")
                .hasSizeGreaterThanOrEqualTo(7);

        List<String> missing = new ArrayList<>();
        List<String> disagreeing = new ArrayList<>();
        for (Map.Entry<String, Declaration> topic : created.entrySet()) {
            if (UNDOCUMENTED_LAB_TOPICS.contains(topic.getKey())) {
                continue;
            }
            Declaration expected = BootstrapScripts.matchDocumented(documented, topic.getKey());
            if (expected == null) {
                missing.add(topic.getKey());
            } else if (expected.partitions() != topic.getValue().partitions()) {
                disagreeing.add("%s : script %d, CLAUDE.md %d".formatted(
                        topic.getKey(), topic.getValue().partitions(), expected.partitions()));
            }
        }

        assertThat(missing).as("topics crees par le script et absents du tableau de CLAUDE.md §2")
                .isEmpty();
        assertThat(disagreeing).as("desaccords sur le nombre de partitions").isEmpty();
    }

    @Test
    @DisplayName("le tableau ne documente pas un topic que plus personne ne cree")
    void theTableDoesNotDocumentATopicNobodyCreates() throws Exception {
        Map<String, Declaration> created = BootstrapScripts.shell();
        Map<String, Declaration> documented = BootstrapScripts.documented();

        List<String> orphans = new ArrayList<>();
        for (String pattern : documented.keySet()) {
            boolean matched = created.keySet().stream()
                    .anyMatch(name -> name.matches(BootstrapScripts.patternToRegex(pattern)));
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
        Map<String, Declaration> created = BootstrapScripts.shell();

        List<String> wrong = new ArrayList<>();
        int business = 0;
        int deadLetter = 0;
        for (Map.Entry<String, Declaration> topic : created.entrySet()) {
            String name = topic.getKey();
            int partitions = topic.getValue().partitions();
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

    /** Reduit les declarations a leur nombre de partitions, pour comparer deux scripts. */
    private static Map<String, Integer> partitions(Map<String, Declaration> declarations) {
        Map<String, Integer> reduced = new LinkedHashMap<>();
        declarations.forEach((name, declaration) -> reduced.put(name, declaration.partitions()));
        return reduced;
    }
}
