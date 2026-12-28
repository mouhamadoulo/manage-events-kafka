package com.formation.eda.analytics.domain;

import com.formation.eda.events.inventory.StockStateChanged;

import java.time.Instant;

/**
 * Le stock <b>absolu</b> d'un article, tel que le dernier etat publie le donne (P9-T10).
 *
 * <p><b>Ce que celui-ci dit et que {@link StockPosition} ne peut pas dire.</b> La position de
 * P9-T3 est repliee depuis des deltas : elle sait combien d'unites ont ete reservees et liberees
 * <i>depuis le debut de la retention du topic</i>, donc elle rend un mouvement NET et jamais un
 * stock. Elle ne connait pas la ligne de base, et le topic d'evenements ne la porte nulle part —
 * c'est meme pour cela que son net peut passer sous zero quand une liberation survit a la
 * reservation qu'elle annule. Ici, il n'y a rien a replier : chaque record <b>remplace</b> le
 * precedent, et le dernier est la verite.
 *
 * <p><b>Le prix de cette simplicite.</b> Elle ne vaut que parce que le producteur se donne la
 * peine de publier un etat, et parce que le topic est compacte. Les deux ne sont pas des details
 * de deploiement : sans la compaction, la cle finirait par disparaitre du log et la table
 * perdrait l'article ; sans l'etat, la compaction detruirait l'information en effacant les
 * deltas intermediaires. La table et le topic se tiennent.
 *
 * <p><b>Et l'absence reste une information.</b> Une cle que la table n'a jamais vue est
 * <b>absente</b>, pas a zero — un article dont rien n'a jamais ete publie n'a pas un stock nul,
 * il a un stock inconnu. C'est la meme regle que le {@code lastKnownAvailable} laisse a
 * {@code null} dans {@link StockPosition} : un zero affirme une rupture jamais observee.
 *
 * @param observedAt l'{@code occurredAt} de l'etat, donc l'instant ou la base a decide — pas
 *                   celui ou le record a ete publie ni celui ou il a ete lu
 */
public record StockLevel(String sku, int available, int reserved, Instant observedAt) {

    public static StockLevel of(StockStateChanged event) {
        return new StockLevel(
                event.sku(),
                event.available(),
                event.reserved(),
                event.envelope().occurredAt());
    }

    /**
     * Le stock physique, disponible plus reserve.
     *
     * <p><b>WHY sans prefixe {@code get}</b> : une methode derivee prefixee {@code get}/{@code is}
     * devient une propriete Jackson, meme sur un record, et partirait dans le JSON du changelog —
     * ou elle echouerait a la relecture, le mapper refusant une propriete inconnue. C'est le piege
     * paye sur {@code EventEnvelope.isRoot()} (CLAUDE.md §5), ici evite par le nom.
     */
    public int onHand() {
        return available + reserved;
    }
}
