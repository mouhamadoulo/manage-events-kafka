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

    /**
     * Le defaut de la PREMIERE version de cette classe, releve par une revue et confirme a la
     * mesure.
     *
     * <p>{@code \p{Cntrl}} est <b>ASCII seul</b> en Java — {@code [\x00-\x1F\x7F]} — alors que
     * {@code str.splitlines()} de Python <b>coupe</b> sur U+0085, U+2028 et U+2029 (mesure :
     * {@code "A\u2028B".splitlines()} rend 2 lignes). C'est un differentiel d'analyseur, et
     * l'analyseur dupe serait <b>le notre</b> : toute la verification de la phase 9 a consiste a
     * compter des lignes de journal avec {@code splitlines()} en Python. Un SKU porteur d'un
     * U+2028 aurait donc forge une ligne dans l'outil de mesure lui-meme, en passant a travers
     * un assainisseur ecrit pour empecher exactement cela.
     */
    @Test
    @DisplayName("neutralise les controles Unicode hors ASCII, que \\p{Cntrl} laissait passer")
    void theUnicodeControlsAreNeutralisedToo() {
        // Ceux qui coupent reellement une ligne chez un lecteur Python : mesure a l'appui.
        assertThat(LogSafe.oneLine("A\u0085B")).as("U+0085 NEL").isEqualTo("A_B");
        assertThat(LogSafe.oneLine("A\u2028B")).as("U+2028 LINE SEPARATOR").isEqualTo("A_B");
        assertThat(LogSafe.oneLine("A\u2029B")).as("U+2029 PARAGRAPH SEPARATOR").isEqualTo("A_B");

        // U+009B CSI ne coupe pas de ligne mais ouvre une sequence de controle de terminal,
        // comme \u001b[ en un seul caractere.
        assertThat(LogSafe.oneLine("A\u009bB")).as("U+009B CSI").isEqualTo("A_B");

        // U+202E inverse le SENS DE LECTURE : il ne coupe rien, mais fait lire une ligne a
        // l'envers dans un terminal, donc afficher autre chose que ce qui est ecrit.
        assertThat(LogSafe.oneLine("A\u202eB")).as("U+202E RIGHT-TO-LEFT OVERRIDE")
                .isEqualTo("A_B");
        assertThat(LogSafe.oneLine("A\u200eB")).as("U+200E LEFT-TO-RIGHT MARK").isEqualTo("A_B");
    }

    @Test
    @DisplayName("laisse passer les lettres accentuees et les symboles imprimables")
    void thePrintableNonAsciiSurvives() {
        // WHY: le motif vise les categories de CONTROLE, pas le non-ASCII. Un filtre par
        // liste blanche ASCII mutilerait les messages du depot, qui sont en francais.
        assertThat(LogSafe.oneLine("référence-éàü")).isEqualTo("référence-éàü");
        assertThat(LogSafe.oneLine("prix-€-120")).isEqualTo("prix-€-120");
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
