package com.formation.eda.order.domain;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Les cinq etats de la saga, <b>sans Kafka, sans Spring, sans base</b> (P10-T1).
 *
 * <p><b>Pourquoi cette enumeration merite ses propres tests</b>, alors que
 * {@code AdvanceOrderServiceTest} exerce deja les transitions : {@link OrderStatus#rank()} rend
 * {@code ordinal()}, donc <b>l'ordre de declaration des constantes EST le chemin nominal</b>.
 * Reordonner l'enumeration — un tri alphabetique bien intentionne, une constante inseree au
 * milieu — reecrit silencieusement chaque decision « trop tot / trop tard » du service : un
 * evenement en avance serait classe en retard, donc envoye en DLT comme une incoherence definitive
 * au lieu d'etre reporte. Rien ne compile differemment, et les tests du service, qui construisent
 * leurs etats par leur nom, resteraient verts.
 *
 * <p>Ces tests epinglent donc l'ordre <b>explicitement</b>, valeur par valeur, et non par un calcul
 * sur {@code ordinal()} qui serait la meme tautologie que la constante {@code LISTENED_STAGES} de
 * la phase 7 (CLAUDE.md §5) : un controle qui tire sa reference de ce qu'il controle.
 */
@DisplayName("OrderStatus, les cinq etats de la saga")
class OrderStatusTest {

    @Test
    @DisplayName("le chemin nominal est declare dans cet ordre exact, et rank() le suit")
    void theNominalPathIsDeclaredInThisExactOrder() {
        // L'ordre du chemin nominal, ecrit a la main : c'est la reference, pas une derivation.
        assertThat(OrderStatus.values()).containsExactly(
                OrderStatus.PENDING_PAYMENT,
                OrderStatus.PENDING_STOCK,
                OrderStatus.PENDING_SHIPMENT,
                OrderStatus.COMPLETED,
                OrderStatus.CANCELLED);

        assertThat(OrderStatus.PENDING_PAYMENT.rank()).isZero();
        assertThat(OrderStatus.PENDING_STOCK.rank()).isEqualTo(1);
        assertThat(OrderStatus.PENDING_SHIPMENT.rank()).isEqualTo(2);
        assertThat(OrderStatus.COMPLETED.rank()).isEqualTo(3);
    }

    @Test
    @DisplayName("un rang plus petit que l'attendu = evenement en AVANCE, donc a reporter")
    void aSmallerRankMeansTheEventIsEarly() {
        // C'est la comparaison exacte que fait AdvanceOrderService.situation() : PaymentAuthorized
        // vise PENDING_STOCK, et une commande encore en PENDING_PAYMENT n'y est pas arrivee.
        assertThat(OrderStatus.PENDING_PAYMENT.rank())
                .isLessThan(OrderStatus.PENDING_STOCK.rank());
        assertThat(OrderStatus.PENDING_STOCK.rank())
                .isLessThan(OrderStatus.PENDING_SHIPMENT.rank());
        assertThat(OrderStatus.PENDING_SHIPMENT.rank())
                .isLessThan(OrderStatus.COMPLETED.rank());
    }

    @Test
    @DisplayName("deux etats du chemin nominal n'ont JAMAIS le meme rang")
    void twoNominalStatesNeverShareARank() {
        // L'egalite des rangs est ce qui declenche l'ecriture : c'est le seul des trois cas qui
        // applique la transition. Deux etats de meme rang rendraient donc un evenement applicable
        // a deux endroits du chemin — et le service n'a aucun autre critere pour les departager.
        List<Integer> ranks = Arrays.stream(OrderStatus.values())
                .filter(status -> status != OrderStatus.CANCELLED)
                .map(OrderStatus::rank)
                .toList();

        assertThat(ranks).doesNotHaveDuplicates().hasSize(4);
    }

    @Test
    @DisplayName("rank() sur CANCELLED LEVE, il ne rend pas une valeur de repli")
    void rankOnCancelledThrows() {
        // Ce qui rend ce test important : l'exception est ce qui oblige chaque appelant a avoir
        // ECARTE le cas terminal avant de comparer. AdvanceOrderService teste donc CANCELLED en
        // PREMIER, et l'ordre de ses branches est porteur : les inverser ferait remonter une
        // IllegalStateException — ni TransientProcessingException, ni NonRetryableEventException —
        // depuis le listener, donc un evenement metier parfaitement normal partirait en DLT en se
        // faisant passer pour une panne (CLAUDE.md §5). Une valeur de repli, elle, aurait rendu ce
        // defaut muet : CANCELLED aurait compare comme un etat du chemin nominal.
        assertThatThrownBy(OrderStatus.CANCELLED::rank)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("CANCELLED")
                .hasMessageContaining("chemin nominal");
    }

    @Test
    @DisplayName("les deux etats terminaux sont COMPLETED et CANCELLED, et eux seuls")
    void onlyCompletedAndCancelledAreTerminal() {
        assertThat(OrderStatus.COMPLETED.isTerminal()).isTrue();
        assertThat(OrderStatus.CANCELLED.isTerminal()).isTrue();

        assertThat(OrderStatus.PENDING_PAYMENT.isTerminal()).isFalse();
        assertThat(OrderStatus.PENDING_STOCK.isTerminal()).isFalse();
        assertThat(OrderStatus.PENDING_SHIPMENT.isTerminal()).isFalse();
    }

    @Test
    @DisplayName("aucun etat n'a ete ajoute sans decider s'il est terminal")
    void noStateWasAddedWithoutDecidingWhetherItIsTerminal() {
        // Un sixieme etat compilerait, passerait les tests ci-dessus, et isTerminal() le rendrait
        // NON terminal par defaut — un etat d'echec oublie se rouvrirait donc indefiniment. Ce
        // test ne previent pas l'ajout : il force a repasser ici, et c'est tout son objet.
        assertThat(OrderStatus.values()).hasSize(5);
    }
}
