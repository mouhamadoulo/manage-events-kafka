package com.formation.eda.inventory.domain;

import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La decision de stock d'une commande, <b>sans base</b> (P10-T1).
 *
 * <p>Quatre statuts, et deux d'entre eux ne sont pas des decisions de ce service :
 * {@link Reservation#RELEASED} dit qu'une reservation a ete rendue, {@link Reservation#CANCELLED}
 * qu'il n'y en aura jamais — c'est la memoire d'annulation de P6-T7, logee <b>dans cette table</b>
 * pour que sa cle primaire arbitre. L'enjeu de ce test est donc moins la valeur des constantes que
 * le fait que les deux predicats ne confondent <b>aucun</b> de ces quatre etats : {@code isReserved}
 * qui repondrait vrai sur {@code RELEASED} ferait conclure qu'une commande annulee tient encore du
 * stock, et {@code isCancelled} qui repondrait faux sur {@code CANCELLED} laisserait passer une
 * autorisation tardive sur une commande deja annulee — le client debite ET la commande annulee,
 * sans plus aucun evenement pour les relier (CLAUDE.md §5).
 */
@DisplayName("Reservation, la decision de stock d'une commande")
class ReservationTest {

    private static final Instant T0 = Instant.parse("2026-12-29T10:00:00Z");

    @Test
    @DisplayName("une reservation reussie ne nomme AUCUN article fautif")
    void aSuccessfulReservationNamesNoSku() {
        Reservation reservation = Reservation.reserved("order-1", T0);

        assertThat(reservation.status()).isEqualTo(Reservation.RESERVED);
        // WHY null et non le SKU reserve : une commande porte n lignes, donc n articles. Un seul
        // champ ne pourrait en nommer qu'un, et ce serait arbitraire. Un refus, lui, est cause par
        // UN article precis — c'est la difference qui justifie l'asymetrie.
        assertThat(reservation.sku()).isNull();
        assertThat(reservation.decidedAt()).isEqualTo(T0);
    }

    @Test
    @DisplayName("un refus nomme l'article qui l'a cause")
    void arefusalNamesTheGuiltySku() {
        Reservation reservation = Reservation.unavailable("order-1", "SKU-RARE", T0);

        assertThat(reservation.status()).isEqualTo(Reservation.UNAVAILABLE);
        assertThat(reservation.sku()).isEqualTo("SKU-RARE");
    }

    @Test
    @DisplayName("l'annulation anticipee est une MEMOIRE, pas une decision de stock")
    void anEarlyCancellationIsAMemory() {
        Reservation reservation = Reservation.cancelled("order-1", T0);

        assertThat(reservation.status()).isEqualTo(Reservation.CANCELLED);
        // Aucun article : il n'y a pas eu de decision de stock, et il n'y en aura pas.
        assertThat(reservation.sku()).isNull();
    }

    @Test
    @DisplayName("isReserved ne dit vrai QUE sur RESERVED")
    void isReservedIsTrueOnlyForReserved() {
        assertThat(Reservation.reserved("order-1", T0).isReserved()).isTrue();

        assertThat(Reservation.unavailable("order-1", "SKU-1", T0).isReserved()).isFalse();
        assertThat(Reservation.cancelled("order-1", T0).isReserved()).isFalse();
        // RELEASED n'a pas de fabrique : la ligne passe par un update. Le predicat doit quand meme
        // le classer correctement, sinon une reservation rendue se lirait comme tenue.
        assertThat(released("order-1").isReserved()).isFalse();
    }

    @Test
    @DisplayName("isCancelled ne dit vrai QUE sur CANCELLED, et surtout pas sur RELEASED")
    void isCancelledIsTrueOnlyForCancelled() {
        assertThat(Reservation.cancelled("order-1", T0).isCancelled()).isTrue();

        // Le couple qu'il ne faut pas confondre : RELEASED est aussi la trace d'une commande
        // annulee, mais une annulation ARRIVEE APRES la reservation. La memoire d'annulation, elle,
        // doit refuser une autorisation tardive ; la reservation rendue n'a rien a refuser.
        assertThat(released("order-1").isCancelled()).isFalse();
        assertThat(Reservation.reserved("order-1", T0).isCancelled()).isFalse();
        assertThat(Reservation.unavailable("order-1", "SKU-1", T0).isCancelled()).isFalse();
    }

    @Test
    @DisplayName("les quatre statuts sont des valeurs distinctes")
    void theFourStatusesAreDistinct() {
        // Deux constantes de meme valeur rendraient les deux predicats vrais ensemble, et la
        // table — dont le statut est une chaine, non une enumeration — ne dirait rien.
        assertThat(new String[] {Reservation.RESERVED, Reservation.UNAVAILABLE,
                Reservation.RELEASED, Reservation.CANCELLED}).doesNotHaveDuplicates();
    }

    private static Reservation released(String orderId) {
        return new Reservation(orderId, Reservation.RELEASED, null, T0);
    }
}
