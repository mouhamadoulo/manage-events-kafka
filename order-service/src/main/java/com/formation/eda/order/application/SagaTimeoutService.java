package com.formation.eda.order.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.ExpiredSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.List;

/**
 * Le balayage des commandes que le temps a abandonnees (§5.3).
 *
 * <p><b>C'est le seul endroit du projet ou un changement d'etat ne vient pas d'un evenement.</b>
 * Toute la saga est faite de reactions a des faits ; ici, le fait est qu'il ne s'est rien passe.
 * Une choregraphie n'a pas d'orchestrateur pour s'en apercevoir, donc chaque agregat doit
 * surveiller <b>son propre</b> abandon — et c'est precisement ce que l'absence d'orchestrateur
 * coute.
 *
 * <p><b>Pourquoi tous les etats non terminaux, et pas seulement {@code PENDING_PAYMENT}.</b> Une
 * commande payee dont le stock ne repond jamais est aussi morte qu'une commande sans paiement, et
 * elle est <b>pire</b> : le client est debite. L'index partiel {@code orders_unfinished_idx} a ete
 * cree en P6-T5 sur exactement ce predicat.
 *
 * <p><b>Ce service ne devine pas la cause de l'abandon</b>, et c'est volontaire : il ne sait pas si
 * le paiement a echoue, si le message s'est perdu, ou si le participant est tombe. Il constate
 * qu'une commande ne bouge plus et publie ce constat. Qui a engage quelque chose le sait, et
 * compensera.
 *
 * <p>WHY ce n'est pas un {@code @Scheduled} directement : l'ordonnancement est une decision de
 * cablage, pas une propriete du balayage. {@link SagaTimeoutServiceTest} appelle donc
 * {@link #sweep()} sans contexte Spring — meme decision que {@code OutboxPublisher} en phase 5.
 */
public class SagaTimeoutService {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutService.class);

    private final OrderSagaStore orders;
    private final OutboxWriter outbox;
    private final OrderEventAppender history;
    private final Duration timeout;
    private final int batchSize;

    public SagaTimeoutService(OrderSagaStore orders, OutboxWriter outbox,
                              OrderEventAppender history, Duration timeout, int batchSize) {
        this.orders = orders;
        this.outbox = outbox;
        this.history = history;
        this.timeout = timeout;
        this.batchSize = batchSize;
    }

    /**
     * Annule les commandes expirees prises par ce tour.
     *
     * <p><b>Une seule transaction pour le lot</b>, et c'est ce qui rend le balayage sur : les
     * lignes restent verrouillees jusqu'au commit, donc une autre instance ne peut pas annuler la
     * meme commande, et un echec en cours de route ne laisse pas la moitie du lot annulee sans son
     * evenement. C'est aussi pourquoi le lot est <b>borne</b>.
     *
     * @return le nombre de commandes annulees par ce tour
     */
    @Transactional
    public int sweep() {
        List<ExpiredSaga> expired = orders.lockExpired(timeout, batchSize);
        if (expired.isEmpty()) {
            // Rien en TRACE : ce balayage tourne toutes les minutes et ne trouve rien 99 fois sur
            // 100. Une ligne par tour noierait celles qui comptent.
            return 0;
        }

        for (ExpiredSaga saga : expired) {
            cancel(saga);
        }

        log.warn("{} commande(s) annulee(s) par expiration ({} sans changement d'etat)",
                expired.size(), timeout);
        return expired.size();
    }

    private void cancel(ExpiredSaga saga) {
        String detail = "expiree apres " + human(saga.stuckFor()) + " en " + saga.status();

        if (!orders.advance(saga.orderId(), saga.status(), OrderStatus.CANCELLED)) {
            // Impossible tant que le verrou du lot est tenu. Lever plutot que continuer : la
            // transaction entiere est annulee, aucune ligne du lot ne part a moitie, et le tour
            // suivant reprendra tout.
            throw new IllegalStateException("transition " + saga.status() + " -> CANCELLED refusee"
                    + " pour la commande " + saga.orderId() + " : l'etat a change sous le verrou");
        }

        // Meme transaction que le changement d'etat. Une commande annulee dont l'evenement
        // manquerait serait le PIRE cas de toute la saga : le client est peut-etre debite, le
        // stock peut-etre reserve, et plus aucun evenement n'existe pour le defaire — car
        // l'expiration, elle, ne se reproduira pas : la commande n'est plus « non terminale ».
        OrderCancelled cancelled = OrderCancelled.byTimeout(
                saga.correlationId(), saga.orderId(), saga.customerId(), detail);

        // QUATRIEME site d'ecriture de l'histoire, et le plus facile a oublier : il ne ressemble
        // pas aux trois autres (pas de cause, pas de verrou pris par lock(), un lot plutot qu'un
        // evenement) et rien dans son code ne designe l'event store. Un grep sur
        // « outbox.write(Topics.ORDER_EVENTS » est ce qui l'a fait trouver — la methode vaut pour
        // tout ajout de ce genre, le depot ayant deja paye un header de contrat oublie a moitie.
        history.record(saga.orderId(), cancelled);

        outbox.write(Topics.ORDER_EVENTS, cancelled);

        log.warn("commande {} annulee par expiration : {} -> {}, OrderCancelled ecrit — {}",
                saga.orderId(), saga.status(), OrderStatus.CANCELLED, detail);
    }

    /** Un age lisible dans une trace et dans un evenement, pas une duree ISO-8601. */
    private static String human(Duration stuckFor) {
        long minutes = stuckFor.toMinutes();
        if (minutes < 1) {
            // Constate le 2026-12-20 sur un timeout court : « expiree apres 0 minutes » est ce
            // qu'un arrondi vers le bas produit, et c'est la seule information que porte le
            // detail de l'evenement.
            return stuckFor.toSeconds() + " secondes";
        }
        if (minutes < 60) {
            return minutes + " minutes";
        }
        long hours = stuckFor.toHours();
        return hours < 48 ? hours + " heures" : stuckFor.toDays() + " jours";
    }
}
