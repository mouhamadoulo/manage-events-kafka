package com.formation.eda.analytics.domain;

import java.time.Instant;

/**
 * Resultat du join de P9-T4 : une ligne de commande confrontee a la position de stock de son SKU.
 *
 * <p><b>Ce n'est PAS une autorisation, et la distinction est la raison d'etre de ce commentaire.</b>
 * La decision de reserver appartient a {@code inventory-service}, qui la prend sous verrou
 * {@code for update} sur la table {@code stock}, dans la transaction qui ecrit le mouvement
 * (CLAUDE.md §5). Ce verdict-ci est un indicateur de read-side, calcule sur un etat agrege, en
 * retard, et partiel. Le lire comme un controle de disponibilite conduirait a survendre : deux
 * commandes concurrentes verraient toutes deux {@code SUFFISANT} sur le meme article.
 *
 * <p><b>Et la preuve sur laquelle il se prononce est perimee par construction.</b>
 * {@code lastKnownAvailable} vient du dernier {@code StockUnavailable} vu — le seul evenement du
 * topic a porter une valeur absolue — qui peut dater de plusieurs jours. D'ou {@link #observedAt}
 * et {@link #evidenceAgeSeconds}, exposes a cote du verdict : un verdict sans l'age de sa preuve
 * se lit comme un fait courant.
 *
 * @param demand   la ligne de commande, re-clee par SKU
 * @param position la position agregee du meme SKU
 */
public record StockCheck(OrderLineDemand demand, StockPosition position) {

    /** Ce que l'on peut dire, y compris qu'on ne peut rien dire. */
    public enum Verdict {
        /**
         * Ce SKU n'a produit <b>aucun</b> mouvement de stock : la table n'en sait rien du tout.
         *
         * <p>Distinct d'{@link #INCONNU}, et la nuance se paie cher a l'usage. {@code INCONNU}
         * dit « cet article bouge, mais sa disponibilite n'a jamais ete annoncee » ;
         * {@code SANS_POSITION} dit « cet article est commande et {@code inventory-service} n'a
         * jamais rien emis a son sujet ». Le second est une anomalie — commande d'un article que
         * l'inventaire ignore — alors que le premier est le cas nominal. Les confondre
         * reviendrait a noyer l'anomalie dans le bruit.
         */
        SANS_POSITION,
        /** L'article bouge, mais sa disponibilite n'a jamais ete observee. */
        INCONNU,
        /** La quantite demandee tient dans la derniere disponibilite observee. */
        SUFFISANT,
        /** Elle n'y tient pas. */
        INSUFFISANT
    }

    public StockCheck {
        if (demand == null || position == null) {
            throw new IllegalArgumentException("une confrontation exige une ligne ET une position");
        }
        if (position.sku() != null && !demand.sku().equals(position.sku())) {
            // WHY: le join se fait SUR la cle. Deux SKU ici signifie que le stream n'a pas ete
            // re-cle, et le verdict porterait sur l'article d'un autre.
            throw new IllegalArgumentException(
                    ("ligne du SKU %s confrontee a la position du SKU %s : le stream n'a pas ete "
                            + "re-cle sur le SKU").formatted(demand.sku(), position.sku()));
        }
    }

    /** Derniere disponibilite observee, ou {@code null} si aucune ne l'a jamais ete. */
    public Integer knownAvailable() {
        return position.lastKnownAvailable();
    }

    /** Horodatage du dernier evenement replie dans la position. */
    public Instant observedAt() {
        return position.lastEventAt();
    }

    /**
     * Age de la preuve, en secondes, ou {@code null} si l'un des deux horodatages manque.
     *
     * <p>Peut etre <b>negatif</b> : la position evolue au fil du traitement, et le join n'etant
     * pas temporellement correct (pas de store versionne ici), une commande ancienne peut etre
     * confrontee a une position plus recente qu'elle. Un age negatif dit exactement cela, et
     * le borner a zero masquerait le defaut.
     */
    public Long evidenceAgeSeconds() {
        if (observedAt() == null || demand.occurredAt() == null) {
            return null;
        }
        return demand.occurredAt().getEpochSecond() - observedAt().getEpochSecond();
    }

    public Verdict verdict() {
        // WHY lastEventAt et non un compteur : c'est le seul champ qui vaut null tant qu'aucun
        // evenement n'a ete replie. Un SKU peut tres bien avoir des compteurs a zero apres un
        // cycle complet (2 reservees, 2 liberees, net 0) — SKU-P6T2 est exactement ce cas.
        if (position.lastEventAt() == null) {
            return Verdict.SANS_POSITION;
        }
        Integer available = knownAvailable();
        if (available == null) {
            return Verdict.INCONNU;
        }
        return demand.quantity() <= available ? Verdict.SUFFISANT : Verdict.INSUFFISANT;
    }
}
