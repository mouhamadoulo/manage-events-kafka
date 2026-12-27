package com.formation.eda.analytics.infrastructure.stream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("neutralisation des valeurs avant journalisation")
class LogSafeTest {

    @Test
    @DisplayName("laisse intacte une valeur ordinaire")
    void theOrdinaryValuePassesThrough() {
        assertThat(LogSafe.oneLine("SKU-P6T3")).isEqualTo("SKU-P6T3");
        assertThat(LogSafe.oneLine("order-1e4dc5ff-e9b2-4362-9407-8288fa3a84f7"))
                .isEqualTo("order-1e4dc5ff-e9b2-4362-9407-8288fa3a84f7");
    }

    /**
     * Le cas qui motive cette classe.
     *
     * <p>Un SKU n'est contraint, a l'entree, que par {@code @NotBlank @Size(max = 64)}, et le
     * JSON Schema par {@code minLength}/{@code maxLength} : <b>aucune classe de caracteres</b>.
     * Un saut de ligne traverse donc le REST, la base, le topic et arrive tel quel dans le
     * journal — ou il fabrique une ligne entiere.
     *
     * <p>Et dans CE depot la consequence depasse l'hygiene : la methode de travail consiste a
     * LIRE les journaux comme preuve ({@code CLAUDE.md} §6.6 — une tache n'est faite qu'apres
     * avoir colle la sortie de sa verification). Une ligne {@code [STOCK]} forgee fabrique
     * exactement l'evidence que le projet traite comme verite terrain.
     */
    @Test
    @DisplayName("neutralise un saut de ligne qui forgerait une ligne de journal")
    void theNewlineCannotForgeALogLine() {
        String forged = "SKU-1\n2026-12-27T13:00:00.000+01:00  INFO 1 --- [STOCK] SKU-FAUX net=999";

        String safe = LogSafe.oneLine(forged);

        assertThat(safe).doesNotContain("\n");
        assertThat(safe).startsWith("SKU-1_");
        assertThat(safe).contains("SKU-FAUX");
    }

    @Test
    @DisplayName("neutralise retour chariot, tabulation et echappement ANSI")
    void theOtherControlCharactersGoToo() {
        // WHY le retour chariot seul : sur un terminal il ramene le curseur en debut de ligne et
        // ecrase ce qui precede — donc il EFFACE une trace sans laisser de saut de ligne.
        assertThat(LogSafe.oneLine("A\rB")).isEqualTo("A_B");
        assertThat(LogSafe.oneLine("A\tB")).isEqualTo("A_B");
        // WHY l'echappement ANSI : \u001b[2J efface l'ecran d'un terminal qui suit le journal.
        assertThat(LogSafe.oneLine("A\u001b[2JB")).isEqualTo("A_[2JB");
    }

    @Test
    @DisplayName("borne la longueur, car le laboratoire contourne la validation REST")
    void theLengthIsCapped() {
        // WHY: LabProducerController ecrit DIRECTEMENT dans les topics, sans passer par
        // PlaceOrderRequest. Le maxLength 64 du schema ne protege donc pas ce chemin.
        String safe = LogSafe.oneLine("S".repeat(500));

        assertThat(safe).hasSizeLessThanOrEqualTo(LogSafe.MAX_LENGTH + 1);
        assertThat(safe).endsWith("…");
    }

    @Test
    @DisplayName("un null se lit « null » et ne casse rien")
    void nullIsRendered() {
        assertThat(LogSafe.oneLine(null)).isEqualTo("null");
    }
}
