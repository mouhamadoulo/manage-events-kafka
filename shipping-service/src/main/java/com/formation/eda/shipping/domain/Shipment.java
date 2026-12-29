package com.formation.eda.shipping.domain;

import java.time.Instant;
import java.util.Locale;

/**
 * L'expedition d'une commande. Une ligne par commande, definitive.
 *
 * <p>Elle repond a « cette commande a-t-elle deja un colis ? », ce que {@code processed_event} ne
 * peut pas dire : celui-la repond « ai-je deja vu cet evenement, dans ce groupe », et un rejeu
 * manuel depuis la DLT le contourne. Ici l'enjeu est physique : deux colis pour une commande.
 *
 * <p><b>Le {@code shipmentId} est derive de la commande</b>, pas tire au hasard. Un identifiant
 * aleatoire rendrait la creation non rejouable : deux passages donneraient deux identifiants, et
 * seule la contrainte de base dirait — trop tard — que l'un est de trop.
 */
public record Shipment(String orderId, String shipmentId, String carrier,
                       String trackingNumber, Instant createdAt) {

    /** Transporteur unique tant que le choix n'est pas un sujet (il le deviendra en phase 9). */
    public static final String DEFAULT_CARRIER = "COLISSIMO";

    public static Shipment of(String orderId, Instant createdAt) {
        return new Shipment(orderId, shipmentIdFor(orderId), DEFAULT_CARRIER,
                trackingNumberFor(orderId), createdAt);
    }

    /** Derive, donc stable : rejouer la creation redonne exactement la meme expedition. */
    public static String shipmentIdFor(String orderId) {
        return "ship-" + orderId;
    }

    /**
     * Derive aussi. Dans un vrai systeme il viendrait du transporteur, par un appel sortant — et
     * cet appel serait le vrai sujet de cette tache : il faudrait le rendre idempotent, ou
     * accepter qu'un rejeu brule un numero. Ici, il est calcule, et la question est notee.
     */
    public static String trackingNumberFor(String orderId) {
        // WHY Locale.ROOT et non toUpperCase() nu : la surcharge sans argument utilise la locale
        // PAR DEFAUT DE LA JVM. En turc, 'i' devient 'I' pointe (U+0130), donc deux instances du
        // service tournant avec des locales differentes deriveraient deux numeros de suivi
        // differents POUR LA MEME COMMANDE — alors que la derivation existe exactement pour etre
        // stable d'un rejeu et d'une instance a l'autre. Le defaut est latent tant que les
        // identifiants sont hexadecimaux (aucun 'i') : il attend le premier qui en porte un.
        return "TRK-" + orderId.replace("order-", "").toUpperCase(Locale.ROOT);
    }
}
