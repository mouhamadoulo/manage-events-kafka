package com.formation.eda.order.api;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.order.domain.RequestedLine;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * Corps de {@code POST /orders}.
 *
 * <p>WHY un DTO distinct de l'evenement : le contrat de l'API HTTP et le contrat de
 * l'evenement Kafka n'ont ni les memes clients ni le meme rythme de changement. Si le
 * controleur acceptait directement un {@code OrderPlaced}, le moindre ajout de champ dans
 * l'API partirait dans le topic, et toute evolution du topic casserait l'API.
 *
 * <h2>Ce que ce corps ne contient plus, depuis P12-T8</h2>
 *
 * <p>Deux champs ont ete <b>retires</b>, et leur retrait est le contenu de la tache. Les garder
 * en les comparant a une source serveur n'aurait pas suffi : tant que le champ existe, un client
 * le renseigne, une bibliotheque le genere, et quelqu'un finit par le croire.
 *
 * <ul>
 *   <li><b>{@code customerId}</b> etait fourni par le client sur un endpoint non authentifie :
 *       n'importe qui pouvait commander au nom d'un autre. Il vient desormais du <b>sujet du
 *       jeton</b>, etabli par une signature que le client ne peut pas forger. Un corps qui le
 *       porte encore est refuse en 400 — cf. {@code ignoreUnknown = false} ci-dessous.</li>
 *   <li><b>{@code unitPrice}</b> etait fourni par le client, borne seulement par
 *       {@code @DecimalMax} et {@code @Digits} : un prix de 0,01 EUR sur un article a 600 EUR
 *       etait donc valide pour la validation, pour la base, pour le schema JSON et pour tout
 *       consumer en aval. Ce n'etait pas theorique : {@code SKU-1} figure dans
 *       {@code order_line} entre <b>9,00</b> et <b>600,00</b>, le meme article. Le prix vient
 *       desormais de la table {@code product}.</li>
 * </ul>
 *
 * <p>La borne qui protegeait contre un {@code BigDecimal} a 10 000 chiffres de decimale n'a pas
 * disparu, elle a change de place : c'est maintenant {@code numeric(9, 2)} dans la table du
 * catalogue. Le client n'envoie plus de decimal du tout.
 *
 * <p>WHY {@code ignoreUnknown = false} : Jackson ignore les proprietes inconnues par defaut, donc
 * un corps contenant encore {@code "customerId": "quelqu-un-d-autre"} serait accepte <b>en
 * silence</b> et la commande partirait au nom de l'appelant. Le client croirait avoir commande
 * pour un tiers, et rien dans la reponse ne le detromperait. Un champ retire doit devenir une
 * erreur, pas un non-evenement.
 */
@JsonIgnoreProperties(ignoreUnknown = false)
public record PlaceOrderRequest(
        @NotEmpty @Size(max = 100) @Valid List<Line> lines,
        @Size(min = 3, max = 3) String currency,

        /**
         * Canal d'arrivee, ajoute par la v2 du contrat {@code OrderPlaced} (P8-T8).
         *
         * <p><b>Facultatif, et absent se lit « inconnu », pas « web ».</b> Un client qui ne le
         * renseigne pas ne dit pas d'ou vient la commande ; lui attribuer un canal plausible
         * fabriquerait une donnee que personne n'a observee. La conversion vers
         * {@link OrderChannel#UNKNOWN} est donc explicite, dans {@link #channelOrUnknown()}.
         *
         * <p>Type enumere et non chaine libre : un canal hors du contrat doit etre refuse en 400 a
         * l'entree, et non voyage jusqu'au topic pour y devenir une valeur que personne ne sait
         * agreger.
         */
        OrderChannel channel) {

    /**
     * Une ligne de commande : un article et une quantite. <b>Pas de prix.</b>
     *
     * <p><b>Le motif du {@code sku} a ete ajoute en P9-T4</b>, apres une revue de securite. Le
     * champ n'etait contraint que par {@code @NotBlank @Size(max = 64)} : un saut de ligne
     * passait donc la validation, la base, le topic, et arrivait tel quel dans les journaux
     * d'{@code analytics-service} ou il fabriquait une ligne entiere — horodatage, niveau et
     * prefixe compris. Dans ce depot les journaux servent de <b>preuve</b> (CLAUDE.md §6.6),
     * donc une ligne forgee fabrique l'evidence elle-meme.
     *
     * <p>Le motif est volontairement etroit, et a ete confronte aux 10 SKU presents dans
     * l'historique du topic avant d'etre pose : aucun n'est rejete. {@code @Size} reste a cote,
     * les deux disant des choses differentes — un motif sans borne laisserait passer 10 000
     * caracteres parfaitement conformes.
     *
     * <p>La contrainte n'a <b>pas</b> ete portee dans le JSON Schema d'{@code OrderPlaced} :
     * {@code json.fail.invalid.schema} vaut {@code true} des deux cotes, donc un seul record
     * historique hors motif echouerait a la deserialisation et partirait en DLT en se faisant
     * passer pour une panne. Et restreindre un champ est une evolution de contrat a negocier,
     * pas un correctif. Le nettoyage cote consommateur ({@code LogSafe}) couvre ce que cette
     * porte ne voit pas : les evenements deja ecrits, et {@code LabProducerController} qui ecrit
     * directement dans les topics.
     */
    @JsonIgnoreProperties(ignoreUnknown = false)
    public record Line(
            @NotBlank @Size(max = 64)
            @Pattern(regexp = "[A-Za-z0-9._-]+",
                    message = "ne peut contenir que des lettres, chiffres, point, tiret bas et "
                            + "tiret")
            String sku,
            @Min(1) @Max(1_000) int quantity) {
    }

    /** Ce que le client demande : des articles et des quantites. Le prix est decide ailleurs. */
    public List<RequestedLine> toRequestedLines() {
        return lines.stream()
                .map(line -> new RequestedLine(line.sku(), line.quantity()))
                .toList();
    }

    public String currencyOrDefault() {
        return currency == null || currency.isBlank() ? "EUR" : currency;
    }

    /** Un canal absent est un canal <b>inconnu</b>, et c'est ce que l'evenement dira. */
    public OrderChannel channelOrUnknown() {
        return channel == null ? OrderChannel.UNKNOWN : channel;
    }
}
