package com.formation.eda.analytics.domain;

import java.time.Instant;

/**
 * Position de stock agregee pour un SKU, construite en repliant les evenements de
 * {@code shop.inventory.events.v1}.
 *
 * <p><b>Ce que cette position est, et surtout ce qu'elle n'est pas.</b> Elle donne le mouvement
 * <b>net reserve</b> depuis le debut de la lecture, et non le stock absolu. La source de verite
 * du stock est la table {@code stock} de {@code inventory-service} ({@code available},
 * {@code reserved} par SKU) ; le topic ne transporte que des <b>deltas</b> —
 * {@code StockReserved} et {@code StockReleased} disent « tant a bouge », jamais « il en reste
 * tant ». Aucune ligne de base n'y figure, donc aucune agregation de ce topic ne peut rendre un
 * absolu.
 *
 * <p><b>Pourquoi ce n'est pas une KTable au sens de {@code builder.table()}.</b> Ce topic est en
 * {@code cleanup.policy=delete} (verifie au broker en P9-T3 ; seul {@code shop.order.store.v1}
 * est compacte dans ce depot). Et meme compacte, il ne conviendrait pas : la compaction garde
 * le <b>dernier</b> record par cle, ce qui a un sens pour un etat et detruit l'information d'un
 * flux de deltas — on perdrait toutes les reservations sauf la derniere. Un {@code table()} sur
 * ce topic serait donc faux deux fois. La KTable se construit ici par
 * {@code groupByKey().aggregate()}, dont le resultat <b>est</b> une KTable, materialisee dans un
 * state store adosse a un changelog, lui, reellement compacte.
 *
 * <p><b>Le net peut etre negatif, et il n'est pas borne.</b> Avec 7 jours de retention, une
 * liberation dont la reservation est tombee hors du log arrive seule. Le resultat depend donc de
 * l'instant ou la lecture a commence. Un {@code Math.max(0, ...)} rendrait le chiffre credible
 * en toute circonstance et effacerait le seul signal qui dit « cette agregation a commence au
 * milieu de l'histoire » : un nombre negatif est un aveu lisible, un zero est un mensonge
 * plausible.
 *
 * @param sku                le SKU, {@code null} tant qu'aucun evenement n'a ete replie
 * @param reservedNet        reservations moins liberations ; peut etre negatif, volontairement
 * @param reservations       nombre de {@code StockReserved} vus
 * @param releases           nombre de {@code StockReleased} vus
 * @param refusals           nombre de {@code StockUnavailable} vus
 * @param lastKnownAvailable derniere disponibilite <b>observee</b>, portee par
 *                           {@code StockUnavailable} — le seul des trois evenements a porter une
 *                           valeur absolue. C'est une observation datee, pas l'etat courant :
 *                           elle vieillit des l'evenement suivant, d'ou le nom.
 *                           {@code null} tant qu'aucun refus n'a ete vu.
 * @param lastEventAt        horodatage du dernier evenement replie, monotone
 */
public record StockPosition(
        String sku,
        int reservedNet,
        int reservations,
        int releases,
        int refusals,
        Integer lastKnownAvailable,
        Instant lastEventAt) {

    /**
     * Valeur initiale de l'agregation, sans SKU.
     *
     * <p>L'{@code Initializer} de Kafka Streams a pour signature {@code () -> V} : il ne recoit
     * pas la cle. Le SKU est donc fixe par l'agregateur, qui la recoit, via {@link #forSku}.
     */
    public static StockPosition empty() {
        return new StockPosition(null, 0, 0, 0, 0, null, null);
    }

    public static StockPosition empty(String sku) {
        return new StockPosition(sku, 0, 0, 0, 0, null, null);
    }

    /** Lie un SKU encore inconnu, ou verifie qu'il ne change pas. */
    public StockPosition forSku(String key) {
        if (sku == null) {
            return new StockPosition(key, reservedNet, reservations, releases, refusals,
                    lastKnownAvailable, lastEventAt);
        }
        if (!sku.equals(key)) {
            // WHY: la cle de partition d'un topic metier EST l'identite de l'agregat (CLAUDE.md
            // §2). Deux SKU dans la meme position voudrait dire que le groupement s'est fait sur
            // autre chose que la cle, et le total serait silencieusement faux.
            throw new IllegalArgumentException(
                    ("position du SKU %s alimentee par un evenement du SKU %s. La cle de "
                            + "partition est l'identite de l'agregat : un melange ici signifie "
                            + "que le groupement ne se fait pas sur la cle.").formatted(sku, key));
        }
        return this;
    }

    public StockPosition reserved(int quantity, Instant at) {
        requirePositive(quantity, "reservee");
        return new StockPosition(sku, reservedNet + quantity, reservations + 1, releases, refusals,
                lastKnownAvailable, latest(at));
    }

    public StockPosition released(int quantity, Instant at) {
        requirePositive(quantity, "liberee");
        return new StockPosition(sku, reservedNet - quantity, reservations, releases + 1, refusals,
                lastKnownAvailable, latest(at));
    }

    public StockPosition refused(int requested, int available, Instant at) {
        requirePositive(requested, "demandee");
        if (available < 0) {
            throw new IllegalArgumentException(
                    "disponibilite negative annoncee par StockUnavailable : " + available);
        }
        // WHY: un refus ne reserve rien, donc reservedNet ne bouge pas. Il apporte en revanche la
        // seule lecture absolue que ce topic produise.
        return new StockPosition(sku, reservedNet, reservations, releases, refusals + 1,
                available, latest(at));
    }

    /**
     * Horodatage monotone.
     *
     * <p>Les records d'une meme partition arrivent dans l'ordre, mais un rejeu ou une
     * reaffectation peut en rejouer d'anciens. Un horodatage qui recule ferait croire que la
     * position a rajeuni.
     */
    private Instant latest(Instant candidate) {
        if (candidate == null) {
            return lastEventAt;
        }
        return lastEventAt == null || candidate.isAfter(lastEventAt) ? candidate : lastEventAt;
    }

    private static void requirePositive(int quantity, String role) {
        if (quantity <= 0) {
            // WHY: les trois evenements declarent des quantites positives. Accepter une valeur
            // negative laisserait deux conventions de signe se melanger dans le meme compteur.
            throw new IllegalArgumentException(
                    "quantite %s non strictement positive : %d".formatted(role, quantity));
        }
    }
}
