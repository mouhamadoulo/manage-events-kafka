package com.formation.eda.analytics.domain;

import java.math.BigDecimal;

/**
 * Le chiffre d'affaires commande sur une fenetre, pour UNE devise.
 *
 * <p><b>Pourquoi la devise est dans l'agregat et non a cote.</b> Additionner 120 EUR et 80 USD
 * donnerait 200 de rien du tout. La devise est donc la cle de groupement, et elle est recopiee
 * ici pour qu'un instantane lu seul — dans un state store, dans un log, demain dans une reponse
 * REST (P9-T6) — reste interpretable sans son contexte. Un montant sans devise est une donnee
 * fausse qui a l'air juste.
 *
 * <p><b>{@code BigDecimal}, et son echelle.</b> Pour de la monnaie, l'echelle fait partie de
 * l'information : 120,00 EUR n'est pas 1,2E+2 EUR, meme si les deux valent le meme nombre. Le
 * depot a deja paye ce piege une fois, cote serialisation (CLAUDE.md §5). La somme de
 * {@code BigDecimal} conserve l'echelle la plus grande des operandes, donc l'addition elle-meme
 * ne perd rien ; c'est au serde de ne pas defaire ce travail, et un test le verifie.
 *
 * @param currency devise ISO, cle de groupement
 * @param orders   nombre de commandes passees dans la fenetre
 * @param total    somme des {@code totalAmount}
 */
public record RevenueSnapshot(String currency, long orders, BigDecimal total) {

    /** L'instantane vide d'une devise : le point de depart de l'agregation. */
    public static RevenueSnapshot empty(String currency) {
        // WHY BigDecimal.ZERO et non new BigDecimal("0.00") : l'echelle du total doit venir des
        // montants reels, pas d'une convention choisie ici. ZERO + 120.00 donne 120.00.
        return new RevenueSnapshot(currency, 0L, BigDecimal.ZERO);
    }

    /** L'instantane d'UNE commande : ce qui transite par le topic de repartition. */
    public static RevenueSnapshot of(String currency, BigDecimal amount) {
        return new RevenueSnapshot(currency, 1L, amount);
    }

    /** Ajoute une commande. Rend un nouvel instantane : un agregat Streams doit etre immuable. */
    public RevenueSnapshot plus(BigDecimal amount) {
        return new RevenueSnapshot(currency, orders + 1, total.add(amount));
    }

    /**
     * Combine deux instantanes. C'est l'operation d'agregation de la topologie.
     *
     * <p><b>Pourquoi le refus et non une somme silencieuse.</b> La topologie groupe PAR devise,
     * donc deux instantanes combines portent forcement la meme — tant que la cle et le champ
     * disent la meme chose. S'ils divergeaient, additionner rendrait un total faux portant une
     * devise au hasard, et rien ne le signalerait : exactement le defaut qu'un montant sans
     * devise fiable produit. Le refus transforme une corruption muette en panne visible, et il
     * ne peut se declencher que sur un vrai defaut de cablage.
     */
    public RevenueSnapshot plus(RevenueSnapshot other) {
        if (!currency.equals(other.currency)) {
            throw new IllegalArgumentException(
                    ("combinaison de deux devises : %s et %s. Le groupement par devise est casse "
                            + "— additionner rendrait un total qui n'a aucune unite.")
                            .formatted(currency, other.currency));
        }
        return new RevenueSnapshot(currency, orders + other.orders, total.add(other.total));
    }

    /**
     * Panier moyen, arrondi au centime.
     *
     * <p>Nomme sans prefixe {@code get}/{@code is} a dessein : un accesseur derive sur un record
     * devient une propriete Jackson et partirait dans le JSON du state store (CLAUDE.md §5).
     * Celui-ci se calcule a la lecture et ne doit pas etre stocke — il se deduit des deux autres
     * champs, et un champ stocke qui peut diverger de ce dont il derive est un bug en attente.
     */
    public BigDecimal averageBasket() {
        if (orders == 0) {
            return BigDecimal.ZERO;
        }
        return total.divide(BigDecimal.valueOf(orders), 2, java.math.RoundingMode.HALF_UP);
    }
}
