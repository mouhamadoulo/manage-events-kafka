package com.formation.eda.shipping.domain;

import java.time.Instant;
import java.util.Locale;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L'expedition d'une commande, <b>sans base ni Kafka</b> (P10-T1).
 *
 * <p>La propriete qui porte tout le pattern : <b>l'identifiant est derive, donc rejouer la creation
 * redonne exactement la meme expedition</b>. Un identifiant tire au hasard rendrait la creation non
 * rejouable — deux passages, deux identifiants, et seule la contrainte de base dirait, trop tard,
 * que l'un est de trop. Ici l'enjeu est physique : deux colis pour une commande.
 *
 * <p>Un test de determinisme ne se contente donc pas de verifier un format : il appelle <b>deux
 * fois</b> et compare, parce que c'est ce que fait un rejeu.
 */
@DisplayName("Shipment, une expedition derivee de sa commande")
class ShipmentTest {

    private static final Instant T0 = Instant.parse("2026-12-29T10:00:00Z");

    @Test
    @DisplayName("deux creations de la meme commande donnent la MEME expedition")
    void twoCreationsGiveTheSameShipment() {
        Shipment first = Shipment.of("order-abc", T0);
        Shipment replay = Shipment.of("order-abc", T0.plusSeconds(3600));

        // Tout est identique sauf l'instant, qui n'entre dans aucun identifiant : c'est
        // precisement ce qui rend le rejeu sur, une heure ou un mois plus tard.
        assertThat(replay.shipmentId()).isEqualTo(first.shipmentId());
        assertThat(replay.trackingNumber()).isEqualTo(first.trackingNumber());
        assertThat(replay.carrier()).isEqualTo(first.carrier());
        assertThat(replay.orderId()).isEqualTo(first.orderId());
    }

    @Test
    @DisplayName("l'identifiant d'expedition prefixe la commande, sans rien perdre")
    void theShipmentIdPrefixesTheOrderId() {
        assertThat(Shipment.shipmentIdFor("order-abc")).isEqualTo("ship-order-abc");
        // La commande reste lisible DANS l'identifiant : un colis orphelin se rattache a sa
        // commande sans consulter la base.
        assertThat(Shipment.of("order-abc", T0).shipmentId()).contains("order-abc");
    }

    @Test
    @DisplayName("deux commandes differentes n'ont jamais la meme expedition")
    void twoOrdersNeverShareAShipment() {
        assertThat(Shipment.shipmentIdFor("order-a"))
                .isNotEqualTo(Shipment.shipmentIdFor("order-b"));
        assertThat(Shipment.trackingNumberFor("order-a"))
                .isNotEqualTo(Shipment.trackingNumberFor("order-b"));
    }

    @Test
    @DisplayName("le numero de suivi retire le prefixe de commande et passe en majuscules")
    void theTrackingNumberDropsThePrefix() {
        assertThat(Shipment.trackingNumberFor("order-abc")).isEqualTo("TRK-ABC");
    }

    @Test
    @DisplayName("le numero de suivi ne depend PAS de la locale par defaut de la JVM")
    void theTrackingNumberDoesNotDependOnTheDefaultLocale() {
        // WHY ce test : String.toUpperCase() sans argument utilise la locale PAR DEFAUT. En turc,
        // 'i' donne 'İ' (U+0130) et non 'I' — donc deux instances du service tournant avec des
        // locales differentes derivent deux numeros de suivi DIFFERENTS pour la meme commande,
        // alors que la derivation existe precisement pour etre stable. Le defaut ne se voit pas
        // sur un identifiant hexadecimal (aucun 'i'), et c'est ce qui le rend latent : il
        // attendrait le premier identifiant de commande qui en contient un.
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr"));
            assertThat(Shipment.trackingNumberFor("order-id-42")).isEqualTo("TRK-ID-42");
        } finally {
            Locale.setDefault(original);
        }
    }

    @Test
    @DisplayName("le transporteur par defaut est celui du contrat")
    void theDefaultCarrierIsTheContractOne() {
        assertThat(Shipment.of("order-abc", T0).carrier()).isEqualTo(Shipment.DEFAULT_CARRIER);
        assertThat(Shipment.DEFAULT_CARRIER).isEqualTo("COLISSIMO");
    }

    @Test
    @DisplayName("l'instant de creation est celui qu'on lui donne, pas celui de l'appel")
    void theCreationInstantIsTheGivenOne() {
        // Le service passe l'instant de l'evenement, pas Instant.now() : un rejeu doit redonner la
        // date du FAIT, sinon l'expedition d'hier se lirait comme creee aujourd'hui.
        assertThat(Shipment.of("order-abc", T0).createdAt()).isEqualTo(T0);
    }
}
