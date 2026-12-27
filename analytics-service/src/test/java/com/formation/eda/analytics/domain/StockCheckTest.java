package com.formation.eda.analytics.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("confrontation d'une ligne de commande a la position de stock")
class StockCheckTest {

    private static final Instant AT = Instant.parse("2026-12-27T10:00:00Z");

    private static OrderLineDemand demand(int quantity) {
        return new OrderLineDemand("order-1", "SKU-1", quantity, AT);
    }

    private static StockPosition observed(int available) {
        return StockPosition.empty("SKU-1").refused(99, available, AT);
    }

    /**
     * Le cas par defaut, et le plus frequent : on ne sait pas.
     *
     * <p>Seul {@code StockUnavailable} porte une valeur absolue. Un SKU qui n'a jamais ete refuse
     * n'a donc jamais annonce sa disponibilite — et c'est le cas de 4 des 6 SKU de l'historique.
     * Rendre {@code SUFFISANT} « parce que rien ne dit le contraire » serait une affirmation
     * fabriquee.
     */
    @Test
    @DisplayName("sans disponibilite observee, le verdict est INCONNU")
    void theVerdictIsUnknownWithoutAnObservation() {
        StockCheck check = new StockCheck(demand(3), StockPosition.empty("SKU-1").reserved(1, AT));

        assertThat(check.knownAvailable()).isNull();
        assertThat(check.verdict()).isEqualTo(StockCheck.Verdict.INCONNU);
    }

    /**
     * Le cas que le {@code leftJoin} de P9-T4 fait exister, et que l'{@code join} interne faisait
     * disparaitre.
     *
     * <p>Mesure sur l'historique avec un join interne : 34 lignes jointes, et SKU-2, SKU-4,
     * SKU-7 et SKU-LIVE <b>entierement absents</b> de la sortie. Des lignes de commande reelles,
     * perdues sans un mot, et justement les plus interessantes — un article commande dont
     * l'inventaire n'a jamais rien dit est une anomalie.
     */
    @Test
    @DisplayName("sans aucun mouvement vu, le verdict est SANS_POSITION et non INCONNU")
    void theVerdictDistinguishesAnAbsentPositionFromASilentOne() {
        StockCheck absent = new StockCheck(demand(3), StockPosition.empty("SKU-1"));
        assertThat(absent.verdict()).isEqualTo(StockCheck.Verdict.SANS_POSITION);

        // WHY la distinction : un cycle complet laisse des compteurs a zero sans etre « absent ».
        // SKU-P6T2 est exactement ce cas sur l'historique (2 reservees, 2 liberees, net 0).
        StockCheck silent = new StockCheck(demand(3),
                StockPosition.empty("SKU-1").reserved(2, AT).released(2, AT));
        assertThat(silent.position().reservedNet()).isZero();
        assertThat(silent.verdict())
                .as("compteurs a zero n'est pas la meme chose qu'aucun evenement")
                .isEqualTo(StockCheck.Verdict.INCONNU);
    }

    @Test
    @DisplayName("compare la quantite demandee a la derniere disponibilite observee")
    void theVerdictComparesAgainstTheLastObservation() {
        assertThat(new StockCheck(demand(3), observed(7)).verdict())
                .isEqualTo(StockCheck.Verdict.SUFFISANT);
        assertThat(new StockCheck(demand(7), observed(7)).verdict())
                .as("egalite : la quantite tient exactement")
                .isEqualTo(StockCheck.Verdict.SUFFISANT);
        assertThat(new StockCheck(demand(8), observed(7)).verdict())
                .isEqualTo(StockCheck.Verdict.INSUFFISANT);
        assertThat(new StockCheck(demand(1), observed(0)).verdict())
                .isEqualTo(StockCheck.Verdict.INSUFFISANT);
    }

    /**
     * Le verdict porte sur une observation <b>perimee</b>, et le test fige ce fait.
     *
     * <p>{@code lastKnownAvailable} date du dernier refus — il peut avoir des jours. Le join
     * stream-table de P9-T4 n'est d'ailleurs pas temporellement correct : sans store versionne
     * (indisponible ici, voir {@code StockEnrichmentTopology}), il voit la table telle qu'elle
     * est au moment du TRAITEMENT, pas a l'instant de la commande.
     */
    @Test
    @DisplayName("expose l'age de l'observation sur laquelle il se prononce")
    void theCheckExposesHowOldItsEvidenceIs() {
        StockPosition position = StockPosition.empty("SKU-1")
                .refused(99, 7, Instant.parse("2026-12-20T10:00:00Z"));
        StockCheck check = new StockCheck(
                new OrderLineDemand("order-1", "SKU-1", 3, Instant.parse("2026-12-27T10:00:00Z")),
                position);

        assertThat(check.observedAt()).isEqualTo(Instant.parse("2026-12-20T10:00:00Z"));
        assertThat(check.evidenceAgeSeconds()).isEqualTo(7 * 24 * 3600L);
    }

    @Test
    @DisplayName("refuse de confronter deux SKU differents")
    void theSkuMustMatch() {
        // WHY: le join se fait SUR la cle. Deux SKU ici signifierait que le stream n'a pas ete
        // re-cle, et le verdict porterait sur l'article d'un autre.
        assertThatThrownBy(() -> new StockCheck(
                new OrderLineDemand("order-1", "SKU-1", 1, AT), StockPosition.empty("SKU-2")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SKU-1")
                .hasMessageContaining("SKU-2");
    }

    @Test
    @DisplayName("une ligne de commande exige un orderId, un SKU et une quantite positive")
    void theDemandValidatesItself() {
        assertThatThrownBy(() -> new OrderLineDemand(null, "SKU-1", 1, AT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrderLineDemand("order-1", " ", 1, AT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrderLineDemand("order-1", "SKU-1", 0, AT))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
