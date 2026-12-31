package com.formation.eda.kafka.topics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.formation.eda.kafka.topics.BootstrapScripts.Declaration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La politique de nettoyage est declaree aux memes TROIS endroits que le nombre de partitions, et
 * elle y a ete fausse plus longtemps (P12-T2, {@code docs/adr/ADR-007-compaction-et-retention.md}).
 *
 * <p><b>Ce que ce test garde, et pourquoi il ne suffit pas de comparer des mots-cles.</b> Les deux
 * scripts d'amorcage et le tableau de {@code CLAUDE.md} §2 annoncaient tous trois
 * {@code compact} pour {@code shop.order.store.v1}, et l'appelaient tous trois « event store ».
 * Les deux affirmations sont incompatibles : un journal d'evenements garde tout son passe, la
 * compaction n'en garde qu'un record par cle. Mesure en P12-T2 sur les 228 evenements reellement
 * en base, rejoues dans un topic compacte clee par {@code orderId} : il en reste <b>114</b>, et
 * les 114 survivants sont <b>tous</b> des {@code OrderCancelled}. Chaque {@code OrderPlaced} —
 * l'evenement qui porte les lignes, le client et le montant — avait disparu. La perte n'est pas de
 * « la moitie au hasard » : c'est exactement ce dont l'etat courant se deduit.
 *
 * <p>Le defaut n'a jamais ete paye parce que ce topic est <b>vide</b> : aucun producteur, aucun
 * consumer, et donc aucun symptome pendant quatre phases. C'est la forme la plus durable de
 * l'erreur de conception — celle qu'aucune execution ne contredit. Ce test tient donc deux choses
 * a la fois : la coherence des trois declarations, et l'<b>etiquette</b>, pour que « event store »
 * ne revienne pas en face d'un {@code compact}.
 *
 * <p><b>Et il garde la moitie oubliee.</b> La fonction de creation des scripts pose
 * {@code min.cleanable.dirty.ratio=0.1} et {@code segment.ms=60000} sur tout topic compacte, parce
 * qu'un segment <b>actif</b> n'est jamais compacte : sans segment ferme, la compaction ne peut
 * rien faire. Mesure : {@code shop.inventory.state.v1-0} annonce 55 records, en porte 26 sur le
 * disque, dont <b>23 versions d'une seule cle</b> figees dans le segment actif — l'ecriture s'est
 * arretee, donc plus aucun record ne vient faire rouler le segment, et {@code segment.ms} ne s'y
 * substitue pas.
 */
@DisplayName("la politique de nettoyage, garde sur ses trois declarations")
class TopicCleanupPolicyCoherenceTest {

    private static final String ALIGN_SHELL = "infra/topics/align-internal-topics.sh";
    private static final String ALIGN_POWERSHELL = "infra/topics/align-internal-topics.ps1";

    @Test
    @DisplayName("les deux scripts declarent la meme politique et la meme retention par topic")
    void bothScriptsDeclareTheSamePolicyAndRetention() throws Exception {
        Map<String, Declaration> shell = BootstrapScripts.shell();
        Map<String, Declaration> powershell = BootstrapScripts.powershell();

        assertThat(shell).hasSizeGreaterThanOrEqualTo(BootstrapScripts.MINIMUM_TOPICS);
        assertThat(powershell).hasSizeGreaterThanOrEqualTo(BootstrapScripts.MINIMUM_TOPICS);

        List<String> disagreeing = new ArrayList<>();
        for (Map.Entry<String, Declaration> topic : shell.entrySet()) {
            Declaration other = powershell.get(topic.getKey());
            if (other == null) {
                // Le test des partitions couvre deja l'absence ; ici on ne compare que ce qui
                // existe des deux cotes, pour que l'echec designe la politique et non le topic.
                continue;
            }
            Declaration mine = topic.getValue();
            if (!mine.cleanupPolicy().equals(other.cleanupPolicy())) {
                disagreeing.add("%s : sh %s, ps1 %s".formatted(
                        topic.getKey(), mine.cleanupPolicy(), other.cleanupPolicy()));
            } else if (!java.util.Objects.equals(mine.retentionSymbol(), other.retentionSymbol())) {
                disagreeing.add("%s : retention sh %s, ps1 %s".formatted(
                        topic.getKey(), mine.retentionSymbol(), other.retentionSymbol()));
            }
        }

        assertThat(disagreeing).as("un topic compacte d'un cote et supprime de l'autre donnerait "
                        + "deux postes au comportement different, chacun avec un script qui "
                        + "« marche »")
                .isEmpty();
    }

    @Test
    @DisplayName("chaque topic cree est documente dans CLAUDE.md avec la meme politique")
    void everyCreatedTopicIsDocumentedWithTheSamePolicy() throws Exception {
        Map<String, Declaration> created = BootstrapScripts.shell();
        Map<String, Declaration> documented = BootstrapScripts.documented();

        List<String> disagreeing = new ArrayList<>();
        int compared = 0;
        for (Map.Entry<String, Declaration> topic : created.entrySet()) {
            if (TopicPartitionCoherenceTest.UNDOCUMENTED_LAB_TOPICS.contains(topic.getKey())) {
                continue;
            }
            Declaration row = BootstrapScripts.matchDocumented(documented, topic.getKey());
            if (row == null) {
                continue;
            }
            compared++;
            // null = la cellule ne nomme ni compact ni delete, ou nomme les deux. On le compte
            // comme un desaccord : une cellule illisible est exactement ce qui a permis a
            // « event store » de tenir quatre phases a cote d'un compact.
            if (!topic.getValue().cleanupPolicy().equals(row.cleanupPolicy())) {
                disagreeing.add("%s : script %s, CLAUDE.md %s".formatted(topic.getKey(),
                        topic.getValue().cleanupPolicy(), row.cleanupPolicy()));
            }
        }

        assertThat(compared).as("topics confrontes au tableau").isGreaterThanOrEqualTo(7);
        assertThat(disagreeing).as("desaccords sur la politique de nettoyage").isEmpty();
    }

    @Test
    @DisplayName("tout topic compacte recoit segment.ms et min.cleanable.dirty.ratio")
    void compactedTopicsGetSegmentMsAndDirtyRatio() throws Exception {
        for (String script : List.of(BootstrapScripts.SHELL, BootstrapScripts.POWERSHELL)) {
            List<String> keys = BootstrapScripts.configKeysForPolicy(script, "compact");
            assertThat(keys).as("reglages poses par %s pour un topic compacte", script)
                    // Sans segment.ms, un labo qui ecrit peu garde UN seul segment, l'actif, que
                    // le nettoyeur ne touche jamais : la politique est posee et la compaction
                    // n'arrive pas. Sans le ratio a 0,1, le defaut de 0,5 attend que la moitie du
                    // log soit sale — ce qui, sur quelques dizaines de records, n'arrive pas non
                    // plus.
                    .contains("segment.ms", "min.cleanable.dirty.ratio");
        }
    }

    @Test
    @DisplayName("une retention par duree ne va qu'avec delete")
    void onlyDeleteTopicsCarryATimeRetention() throws Exception {
        Map<String, Declaration> created = BootstrapScripts.shell();

        List<String> wrong = new ArrayList<>();
        for (Map.Entry<String, Declaration> topic : created.entrySet()) {
            Declaration declaration = topic.getValue();
            boolean compacted = "compact".equals(declaration.cleanupPolicy());
            if (compacted && declaration.retentionSymbol() != null) {
                // Une duree sur un topic compacte se lit « on garde l'etat courant, mais pas
                // plus de N jours » : l'etat d'une cle inactive disparaitrait, et la table que
                // ce topic sert a reconstruire perdrait ses articles les moins mouvementes.
                wrong.add(topic.getKey() + " : compact AVEC retention par duree");
            }
        }

        assertThat(wrong).as("politique et retention incompatibles").isEmpty();
    }

    @Test
    @DisplayName("les deux scripts d'alignement des changelogs posent les memes valeurs")
    void bothAlignmentScriptsUseTheSameValues() throws Exception {
        // Les changelogs ne sont pas crees a l'amorcage : Streams les cree lui-meme au premier
        // demarrage d'une topologie a etat, et la configuration du binder ne vaut qu'a la
        // CREATION — mesure en P12-T2, les quatre changelogs deja crees n'ont rien recu apres un
        // redemarrage complet avec la configuration en place. D'ou un second couple de scripts,
        // qui herite du meme risque de divergence que le premier.
        long shellSegment = numberIn(ALIGN_SHELL, "(?i)segment_?ms\\s*=\\s*'?(\\d+)");
        long powershellSegment = numberIn(ALIGN_POWERSHELL, "(?i)segment_?ms\\s*=\\s*'?(\\d+)");
        assertThat(shellSegment).as("segment.ms des deux scripts d'alignement")
                .isEqualTo(powershellSegment)
                // Memes bornes que le test de cablage d'analytics-service : le defaut du broker
                // est 7 jours, et le laisser revient a ne rien poser.
                .isBetween(60_000L, 3_600_000L);

        String shellRatio = textIn(ALIGN_SHELL, "(?i)dirty_?ratio\\s*=\\s*'?([\\d.]+)");
        String powershellRatio = textIn(ALIGN_POWERSHELL, "(?i)dirty_?ratio\\s*=\\s*'?([\\d.]+)");
        assertThat(shellRatio).as("min.cleanable.dirty.ratio des deux scripts d'alignement")
                .isEqualTo(powershellRatio);
        assertThat(Double.parseDouble(shellRatio)).isLessThanOrEqualTo(0.2d);
    }

    @Test
    @DisplayName("aucune ligne du tableau ne presente un topic compacte comme un journal")
    void noCompactedTopicIsDocumentedAsAJournal() throws Exception {
        Map<String, Declaration> documented = BootstrapScripts.documented();
        Map<String, String> cells = BootstrapScripts.documentedCells();

        assertThat(cells).as("cellules « Nettoyage » lues dans le tableau")
                .hasSizeGreaterThanOrEqualTo(7);

        List<String> suspect = new ArrayList<>();
        for (Map.Entry<String, Declaration> row : documented.entrySet()) {
            if (!"compact".equals(row.getValue().cleanupPolicy())) {
                continue;
            }
            String cell = cells.getOrDefault(row.getKey(), "").toLowerCase(java.util.Locale.ROOT);
            // « event store », « journal », « historique » : trois facons de promettre tout le
            // passe la ou la compaction n'en garde qu'un record par cle. L'etiquette est ce qui
            // a tenu quatre phases, et elle a tenu parce qu'elle ne coutait rien a un topic vide.
            for (String promesse : List.of("event store", "journal", "historique")) {
                if (cell.contains(promesse)) {
                    suspect.add("%s : « %s » en face d'un compact".formatted(
                            row.getKey(), promesse));
                }
            }
        }

        assertThat(suspect).as("un topic compacte ne porte pas un passe : il porte un etat par "
                        + "cle. Mesure P12-T2 : 228 evenements clees par orderId tombent a 114, "
                        + "tous des OrderCancelled, donc plus aucun agregat reconstructible")
                .isEmpty();
    }

    /**
     * Le premier groupe du motif, cherche dans un script debarrasse de ses commentaires.
     *
     * <p>Le nettoyage n'est pas une precaution de style : les deux scripts d'alignement
     * <b>expliquent</b> leurs deux valeurs en toutes lettres, « segment.ms est a 10 minutes et
     * non 60 secondes ». Sans retrait des commentaires, un motif sur {@code segment.ms} trouverait
     * la prose avant le reglage — le piege paye en P11-T3, ou un garde-fou etait satisfait par son
     * propre commentaire, puis en P11-T4 par la declaration de sa methode d'assistance.
     */
    private static String textIn(String relative, String regex) throws java.io.IOException {
        java.util.regex.Matcher m = java.util.regex.Pattern.compile(regex)
                .matcher(BootstrapScripts.readWithoutComments(relative));
        assertThat(m.find()).as("motif %s introuvable dans %s", regex, relative).isTrue();
        return m.group(1);
    }

    private static long numberIn(String relative, String regex) throws java.io.IOException {
        return Long.parseLong(textIn(relative, regex));
    }
}
