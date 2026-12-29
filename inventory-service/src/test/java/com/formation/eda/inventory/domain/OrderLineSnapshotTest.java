package com.formation.eda.inventory.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La ligne de commande telle que {@code inventory-service} la retient, <b>sans base</b> (P10-T1).
 *
 * <p>Ces deux gardes protegent la <b>liste attendue</b> de la projection des lignes : c'est elle
 * qui dit « cette commande est entierement servie ». Une quantite nulle ou negative y entrerait
 * comme une ligne a servir que rien ne servirait jamais — la commande n'arriverait donc jamais a
 * {@code COMPLETED}, et le symptome serait l'<b>absence</b> d'un evenement, dont personne ne vient
 * se plaindre (CLAUDE.md §5).
 */
@DisplayName("OrderLineSnapshot, une ligne de commande a servir")
class OrderLineSnapshotTest {

    @Test
    @DisplayName("une ligne valide est acceptee telle quelle")
    void avalidLineIsAccepted() {
        OrderLineSnapshot line = new OrderLineSnapshot("SKU-1", 3);

        assertThat(line.sku()).isEqualTo("SKU-1");
        assertThat(line.quantity()).isEqualTo(3);
    }

    @Test
    @DisplayName("une quantite nulle est refusee : une ligne a zero n'est pas une ligne")
    void azeroQuantityIsRejected() {
        assertThatThrownBy(() -> new OrderLineSnapshot("SKU-1", 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quantity doit etre > 0");
    }

    @Test
    @DisplayName("une quantite negative est refusee, et le message dit laquelle")
    void anegativeQuantityIsRejected() {
        // Le message porte la valeur recue : sans elle, un defaut de mapping se lirait comme un
        // refus generique et il faudrait rejouer pour savoir ce qui etait arrive.
        assertThatThrownBy(() -> new OrderLineSnapshot("SKU-1", -2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("-2");
    }

    @Test
    @DisplayName("un sku vide ou blanc est refuse, pas seulement null")
    void ablankSkuIsRejected() {
        // Le SKU est la CLE de partition du topic d'inventaire : une chaine d'espaces porterait sa
        // propre partition, se lirait comme vide a l'ecran, et ne correspondrait a aucun article.
        for (String blank : new String[] {null, "", "   "}) {
            assertThatThrownBy(() -> new OrderLineSnapshot(blank, 1))
                    .as("sku = %s", blank == null ? "null" : "\"" + blank + "\"")
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("sku");
        }
    }
}
