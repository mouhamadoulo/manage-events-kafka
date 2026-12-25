package com.formation.eda.inventory.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ce que P7-T5 mesure est un ECART entre deux scenarios ; ce test porte sur l'outil qui decide si
 * cet ecart veut dire quelque chose.
 *
 * <p>WHY tester une statistique de trois lignes : le piege de la phase 3 (CLAUDE.md §5) n'est pas
 * un piege de calcul, c'est un piege de <b>conclusion</b> — « la dispersion entre essais d'un meme
 * scenario depasse souvent l'ecart entre scenarios ». Un resultat qui ne rend qu'une moyenne laisse
 * ce piege entier, et il se paie en conclusion inversee, pas en exception. {@link ThroughputStats}
 * existe pour rendre la dispersion <b>obligatoire a lire</b>, et un test est le seul moyen de
 * garantir qu'une refactorisation ne la remplacera pas par une moyenne « plus lisible ».
 */
@DisplayName("ThroughputStats")
class ThroughputStatsTest {

    @Test
    @DisplayName("la mediane est la valeur centrale, l'ordre d'arrivee n'y change rien")
    void theMedianIsTheMiddleValueWhateverTheInputOrder() {
        // WHY la mediane et non la moyenne : un seul essai ralenti par une pause de GC ou un fsync
        // du broker deplace la moyenne de trois essais de plus que l'ecart qu'on cherche a mesurer.
        ThroughputStats stats = ThroughputStats.of(1_000, List.of(500L, 100L, 200L));

        assertThat(stats.medianDurationMs()).isEqualTo(200L);
        assertThat(stats.minDurationMs()).isEqualTo(100L);
        assertThat(stats.maxDurationMs()).isEqualTo(500L);
        assertThat(stats.runs()).isEqualTo(3);
    }

    @Test
    @DisplayName("sur un nombre pair d'essais, la mediane est la moyenne des deux valeurs centrales")
    void theMedianOfAnEvenNumberOfRunsAveragesTheTwoMiddleValues() {
        ThroughputStats stats = ThroughputStats.of(1_000, List.of(100L, 200L, 300L, 400L));

        assertThat(stats.medianDurationMs()).isEqualTo(250L);
    }

    @Test
    @DisplayName("le debit est calcule essai par essai, et rendu avec son minimum et son maximum")
    void theThroughputIsComputedPerRun() {
        // 1 000 messages en 100 ms = 10 000 msg/s ; en 500 ms = 2 000 msg/s.
        ThroughputStats stats = ThroughputStats.of(1_000, List.of(500L, 100L, 200L));

        assertThat(stats.messagesPerSecond()).containsExactly(2_000L, 10_000L, 5_000L);
        assertThat(stats.medianMessagesPerSecond()).isEqualTo(5_000L);
        assertThat(stats.minMessagesPerSecond()).isEqualTo(2_000L);
        assertThat(stats.maxMessagesPerSecond()).isEqualTo(10_000L);
    }

    @Test
    @DisplayName("la dispersion est rendue en pourcentage de la mediane")
    void theSpreadIsReportedAsAPercentageOfTheMedian() {
        // (10 000 - 2 000) / 5 000 = 160 %. Un ecart de 20 % entre deux scenarios ne veut alors
        // rien dire : c'est la phrase que ce champ doit rendre impossible a ne pas lire.
        ThroughputStats stats = ThroughputStats.of(1_000, List.of(500L, 100L, 200L));

        assertThat(stats.spreadPercent()).isEqualTo(160L);
    }

    @Test
    @DisplayName("un essai unique a une dispersion nulle, ce qui ne la rend pas fiable")
    void aSingleRunHasNoSpread() {
        ThroughputStats stats = ThroughputStats.of(1_000, List.of(250L));

        assertThat(stats.runs()).isEqualTo(1);
        assertThat(stats.spreadPercent()).isZero();
        assertThat(stats.medianDurationMs()).isEqualTo(250L);
    }

    @Test
    @DisplayName("une duree nulle est ramenee a 1 ms plutot que de rendre un debit infini")
    void aZeroDurationIsClampedToOneMillisecond() {
        // Un compteur en millisecondes rend 0 pour tout ce qui dure moins d'une milliseconde. Sans
        // ce plancher, le debit serait une division par zero — et une rafale assez petite pour
        // mesurer 0 ms ne mesure de toute facon rien d'autre que la resolution de l'horloge.
        ThroughputStats stats = ThroughputStats.of(10, List.of(0L));

        assertThat(stats.medianDurationMs()).isEqualTo(1L);
        assertThat(stats.medianMessagesPerSecond()).isEqualTo(10_000L);
    }

    @Test
    @DisplayName("zero essai est une erreur, pas un debit de zero")
    void noRunAtAllIsAnError() {
        // WHY lever plutot que rendre des zeros : « 0 msg/s » se lit comme une MESURE — le
        // scenario serait repute infiniment lent — alors qu'aucune mesure n'a eu lieu. C'est le
        // meme trou que `containsAll` sur un ensemble vide (CLAUDE.md §5) : une absence qui se
        // presente comme un resultat.
        assertThatThrownBy(() -> ThroughputStats.of(1_000, List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("aucun essai");
    }

    @Test
    @DisplayName("un nombre de messages nul est une erreur")
    void aZeroMessageCountIsAnError() {
        assertThatThrownBy(() -> ThroughputStats.of(0, List.of(100L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("count");
    }
}
