package com.formation.eda.inventory.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.StockState;
import com.formation.eda.kafka.outbox.OutboxWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Amorcage du topic d'etat : publie l'etat courant de <b>tout</b> le stock (P9-T10).
 *
 * <p><b>Pourquoi un topic d'etat a besoin d'etre amorce.</b> Une {@code KTable} ne connait que
 * les cles dont elle a vu passer un record. Un article qui n'a pas bouge depuis la creation du
 * topic y est donc <b>absent</b> — pas a zero, absent — alors que la base le connait depuis
 * toujours. Sans amorcage, la table ne dirait la verite que sur les articles recemment
 * mouvementes, et serait silencieusement partielle sur les autres : exactement le genre de
 * resultat plausible et faux que toute cette phase cherche a rendre visible.
 *
 * <p><b>C'est aussi ce qui distingue un topic d'etat d'un topic d'evenements.</b> Un topic
 * d'evenements raconte ce qui s'est passe depuis qu'il existe, et personne n'attend de lui qu'il
 * raconte l'avant. Un topic d'etat pretend dire ce qui <b>est</b> : sa completude fait partie du
 * contrat, et elle doit donc etre fabriquee une fois.
 *
 * <p><b>Pourquoi par l'outbox et non par un envoi direct.</b> Ces records concourent avec ceux des
 * mouvements, sur les memes cles. L'outbox sequence par agregat — ici le {@code sku} — donc un
 * etat d'amorcage et un etat de mouvement du meme article restent ordonnes entre eux. Sur un topic
 * compacte, c'est vital : le dernier record ecrit est celui qui survit, et un amorcage qui
 * doublerait un mouvement concurrent figerait le stock sur une valeur perimee <b>pour toujours</b>.
 *
 * <p><b>Et c'est une operation d'exploitation, pas un cas d'usage metier.</b> Elle n'est declenchee
 * par aucun evenement : quelqu'un la demande, apres avoir cree le topic ou apres l'avoir purge.
 * Elle est donc exposee par un endpoint du profil {@code lab}, et pas par un listener.
 */
public class PublishStockStateService {

    private static final Logger log = LoggerFactory.getLogger(PublishStockStateService.class);

    private final InventoryLedger ledger;
    private final OutboxWriter outbox;

    public PublishStockStateService(InventoryLedger ledger, OutboxWriter outbox) {
        this.ledger = ledger;
        this.outbox = outbox;
    }

    /**
     * Publie une photographie de tout le stock.
     *
     * <p>Transactionnel, mais <b>sans verrou</b> : voir {@code InventoryLedger#allStock()}. Un
     * etat publie puis immediatement perime par un mouvement concurrent est corrige par
     * l'evenement de ce mouvement, dont la sequence d'outbox est plus grande sur le meme agregat.
     * Verrouiller tout le stock bloquerait toutes les reservations le temps de la publication,
     * pour une garantie que la sequence donne deja.
     *
     * @return le nombre d'articles publies
     */
    @Transactional
    public int publishSnapshot() {
        List<StockState> stock = ledger.allStock();
        for (StockState state : stock) {
            outbox.write(Topics.INVENTORY_STATE, StockStateChanged.snapshot(
                    state.sku(), state.available(), state.reserved()));
        }
        log.info("amorcage du topic d'etat : {} article(s) publie(s)", stock.size());
        return stock.size();
    }
}
