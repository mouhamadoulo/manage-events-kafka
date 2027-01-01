package com.formation.eda.kafka.cluster;

import com.formation.eda.kafka.observability.ObservabilityWiringTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.formation.eda.kafka.observability.AlertingRulesTest.withoutComments;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous du profil à trois nœuds (P12-T6) : {@code replication.factor=3},
 * {@code min.insync.replicas=2}.
 *
 * <p>Quatre faits que rien d'autre ne garde, et le premier est le plus important.
 *
 * <p><b>1. Trois blocs recopiés divergent, et ici la divergence serait INVISIBLE.</b> Ce dépôt
 * l'a déjà payé sur deux scripts de création de topics — {@code shop.fraud.events.v1} a vécu
 * dans le {@code .sh} sans jamais entrer dans le {@code .ps1}, et seul le script qu'on ne lance
 * pas était complet. Sur trois brokers c'est pire : {@code min.insync.replicas} est appliqué par
 * le <b>leader</b> de la partition, donc un seul nœud resté à 1 ne casserait rien tant qu'il ne
 * mène aucune partition, puis rendrait la garantie fausse au premier déplacement de leadership.
 * Aucune erreur, aucun log. D'où une ancre YAML unique, et ce test qui vérifie que les réglages
 * partagés n'existent qu'en <b>un</b> exemplaire dans le fichier.
 *
 * <p><b>2. Le facteur de réplication et le minimum d'ISR ne disent pas la même chose, et c'est
 * leur écart qui achète la disponibilité.</b> 3 copies dont 2 doivent accuser réception : perdre
 * un nœud laisse 2 ISR et les écritures continuent. Les poser égaux (3 et 3) rendrait le cluster
 * indisponible à la première panne — mesuré en P12-T6 : sur un topic à
 * {@code min.insync.replicas=3} et ISR tombé à 2, le producteur reçoit
 * {@code NOT_ENOUGH_REPLICAS}.
 *
 * <p><b>3. Un quorum de trois tolère la perte d'UN membre.</b> Les trois votants doivent être
 * listés, faute de quoi le quorum n'est pas celui qu'on croit — et un voteur manquant ne se voit
 * pas tant que personne ne tombe.
 *
 * <p><b>4. CLAUDE.md §1 vaut aussi ici</b> : tout port publié est lié à {@code 127.0.0.1}.
 */
@DisplayName("Profil cluster : trois nœuds KRaft (P12-T6)")
class ClusterProfileWiringTest {

    private static final String COMPOSE = "infra/docker-compose.yml";
    private static final List<String> NOEUDS = List.of("kafka-1", "kafka-2", "kafka-3");

    private static String compose() throws IOException {
        return withoutComments(Files.readString(ObservabilityWiringTest.repositoryRoot().resolve(COMPOSE)));
    }

    @Test
    @DisplayName("les reglages partages vivent en UN exemplaire, pas un par noeud")
    void theSharedSettingsAreDeclaredOnce() throws IOException {
        String yaml = compose();

        // Le coeur du garde-fou. Recopier ces lignes dans les trois blocs compilerait, demarrerait,
        // et laisserait la porte ouverte a ce qu'une des trois devienne fausse.
        assertThat(occurrences(yaml, "KAFKA_MIN_INSYNC_REPLICAS"))
                .as("min.insync.replicas doit venir de l'ancre, pas etre recopie par noeud")
                .isEqualTo(1);
        assertThat(occurrences(yaml, "KAFKA_DEFAULT_REPLICATION_FACTOR")).isEqualTo(1);
        assertThat(occurrences(yaml, "KAFKA_CONTROLLER_QUORUM_VOTERS: 11@")).isEqualTo(1);

        // Et chaque noeud doit vraiment TIRER de l'ancre : la declarer sans la referencer
        // laisserait les trois blocs sans aucun de ces reglages.
        assertThat(occurrences(yaml, "<<: *kafka-cluster-env"))
                .as("les trois noeuds doivent referencer l'ancre")
                .isEqualTo(NOEUDS.size());
    }

    @Test
    @DisplayName("trois copies, deux accuses : l'ecart est la disponibilite")
    void theReplicationFactorExceedsTheMinimumIsr() throws IOException {
        String yaml = compose();

        assertThat(yaml).contains("KAFKA_DEFAULT_REPLICATION_FACTOR: 3");
        assertThat(yaml).contains("KAFKA_MIN_INSYNC_REPLICAS: 2");
        // Les topics internes aussi : un __consumer_offsets a 1 replique annulerait tout le
        // benefice, et c'est le genre de ligne qu'on oublie parce qu'aucun topic metier ne la
        // nomme.
        assertThat(yaml).contains("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3");
        assertThat(yaml).contains("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3");
        assertThat(yaml).contains("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2");
    }

    @Test
    @DisplayName("les trois votants du quorum sont la, et les identifiants sont distincts")
    void theQuorumListsAllThreeVoters() throws IOException {
        String yaml = compose();

        assertThat(yaml).contains("11@kafka-1:9093,12@kafka-2:9093,13@kafka-3:9093");
        assertThat(List.of("KAFKA_NODE_ID: 11", "KAFKA_NODE_ID: 12", "KAFKA_NODE_ID: 13"))
                .allSatisfy(id -> assertThat(occurrences(yaml, id))
                        .as("%s doit apparaitre exactement une fois", id).isEqualTo(1));
    }

    @Test
    @DisplayName("chaque noeud annonce SON port, et tout port publie est sur 127.0.0.1")
    void everyPublishedPortIsBoundToLoopback() throws IOException {
        String yaml = compose();

        for (int i = 0; i < NOEUDS.size(); i++) {
            String port = "910" + (i + 1);
            assertThat(yaml).contains("\"127.0.0.1:" + port + ":9092\"");
            assertThat(yaml).contains("EXTERNAL://localhost:" + port);
        }

        // CLAUDE.md §1, derive du FICHIER : toute ligne de port publie commence par 127.0.0.1.
        Matcher m = Pattern.compile("(?m)^\\s+- \"([^\"]+:)?\\d+:\\d+\"").matcher(yaml);
        while (m.find()) {
            assertThat(m.group()).as("port publie non lie au loopback : %s", m.group().strip())
                    .contains("127.0.0.1:");
        }
    }

    @Test
    @DisplayName("les deux scripts de topics acceptent la replication, tous les deux")
    void bothTopicScriptsAcceptTheReplicationFactor() throws IOException {
        // Le piege deja paye : deux declarations paralleles, et celle qu'on ne lance pas est la
        // seule complete. §3 de CLAUDE.md fait lancer les commandes en PowerShell.
        Path racine = ObservabilityWiringTest.repositoryRoot();
        for (String script : List.of("infra/topics/create-topics.sh", "infra/topics/create-topics.ps1")) {
            String texte = Files.readString(racine.resolve(script));
            assertThat(texte).as("%s doit accepter KAFKA_REPLICATION_FACTOR", script)
                    .contains("KAFKA_REPLICATION_FACTOR");
            assertThat(texte).as("%s doit accepter KAFKA_MIN_ISR", script)
                    .contains("KAFKA_MIN_ISR");
            assertThat(texte).as("%s ne doit plus figer la replication a 1", script)
                    .doesNotContain("--replication-factor', '1'")
                    .doesNotContain("--replication-factor 1");
        }
    }

    private static int occurrences(String texte, String aiguille) {
        int n = 0;
        for (int i = texte.indexOf(aiguille); i >= 0; i = texte.indexOf(aiguille, i + 1)) {
            n++;
        }
        return n;
    }
}
