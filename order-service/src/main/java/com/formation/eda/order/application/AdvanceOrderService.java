package com.formation.eda.order.application;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.NonRetryableEventException;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import com.formation.eda.order.domain.OrderSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.util.Set;
import java.util.TreeSet;

/**
 * La machine a etats de l'agregat {@code Order} : elle fait avancer la commande jusqu'a
 * {@code COMPLETED}.
 *
 * <p><b>C'est le seul composant du projet qui voie la saga en entier.</b> Les quatre autres
 * services reagissent chacun a un fait et en publient un autre, sans rien savoir de la suite.
 * Celui-ci recoit les reponses des trois domaines — paiement, stock, expedition — et il est seul a
 * savoir qu'il n'en manque plus aucune.
 *
 * <p><b>Une machine a etats, pas une sequence.</b> Les trois topics consommes n'ont entre eux
 * <b>aucune</b> garantie d'ordre ({@code docs/saga-commande.md} §6.1) : un {@code ShipmentCreated}
 * peut arriver avant le {@code PaymentAuthorized} qui l'a cause. Chaque reponse est donc traitee
 * par rapport a l'etat <b>courant</b>, et il n'y a que trois reponses possibles :
 * <ul>
 *   <li>l'etat attendu est celui qu'on a → on applique ;
 *   <li>l'etat attendu est <b>devant</b> → l'evenement est arrive trop tot : on <b>leve</b> une
 *       exception transitoire, et son attente devient un etage de retry, donc un topic visible
 *       (ADR-005) ;
 *   <li>l'etat attendu est <b>derriere</b> → l'evenement est relivre : il n'y a rien a faire, et on
 *       sort normalement.
 * </ul>
 *
 * <p><b>WHY « trop tot » leve et « trop tard » ne leve pas.</b> La marque d'idempotence est posee
 * <b>avant</b> le traitement (phase 4). Sortir normalement d'un chemin ou il reste du travail
 * laisserait la marque en place, et le record serait classe doublon au passage suivant : la
 * commande resterait bloquee pour toujours, sans un mot (CLAUDE.md §5). A l'inverse, lever sur une
 * relivraison renverrait un evenement parfaitement sain dans les etages de retry puis en DLT, en le
 * faisant passer pour une panne — le symptome le plus trompeur de ce projet.
 *
 * <p><b>Aucun evenement n'est publie aux transitions intermediaires.</b> « La commande attend le
 * stock » n'interesse personne d'autre que ce service ; publier chaque pas transformerait la saga
 * en bavardage et ferait de l'etat interne un contrat. Seules les transitions <b>terminales</b> en
 * produisent un, et ce sont les deux seules sorties de la saga : {@code OrderCompleted} quand elle
 * aboutit, {@code OrderCancelled} quand elle echoue — et c'est ce second evenement qui declenche
 * <b>toutes</b> les compensations (§5, ADR-004).
 */
public class AdvanceOrderService {

    /** Ce qui s'est reellement passe. Rendu au listener, qui le journalise. */
    public enum Outcome {
        /** L'etat de la commande vient de changer. */
        ADVANCED,
        /**
         * La reponse est enregistree, mais il en manque encore : rien d'autre n'a eu lieu.
         *
         * <p>Cas <b>normal</b> et majoritaire : sur une commande de 3 lignes, 2 reservations sur 3
         * finissent ainsi.
         */
        WAITING,
        /**
         * L'evenement a deja ete pris en compte : la commande est plus avancee que l'etat qu'il
         * vise. Cas normal apres un rejeu.
         */
        ALREADY_APPLIED
    }

    private static final Logger log = LoggerFactory.getLogger(AdvanceOrderService.class);

    private final OrderSagaStore orders;
    private final OutboxWriter outbox;
    private final OrderEventAppender history;

    public AdvanceOrderService(OrderSagaStore orders, OutboxWriter outbox,
                               OrderEventAppender history) {
        this.orders = orders;
        this.outbox = outbox;
        this.history = history;
    }

    @Transactional
    public Outcome onPaymentAuthorized(PaymentAuthorized authorized) {
        OrderSaga saga = situation(authorized.orderId(), OrderStatus.PENDING_PAYMENT,
                PaymentAuthorized.TYPE);
        if (saga == null) {
            return Outcome.ALREADY_APPLIED;
        }

        advance(saga, OrderStatus.PENDING_PAYMENT, OrderStatus.PENDING_STOCK);
        log.info("commande {} payee (autorisation {}) : {} -> {}",
                saga.orderId(), authorized.authorizationId(),
                OrderStatus.PENDING_PAYMENT, OrderStatus.PENDING_STOCK);
        return Outcome.ADVANCED;
    }

    @Transactional
    public Outcome onStockReserved(StockReserved reserved) {
        String orderId = reserved.orderId();
        OrderSaga saga = situation(orderId, OrderStatus.PENDING_STOCK, StockReserved.TYPE);
        if (saga == null) {
            return Outcome.ALREADY_APPLIED;
        }

        boolean fresh = orders.recordReservation(orderId, reserved.sku(), reserved.quantity());

        // Comparer des ENSEMBLES de sku distincts, jamais incrementer un compteur : c'est tout le
        // piege §6.2, et c'est la cle primaire (order_id, sku) qui le rend vrai.
        Set<String> expected = new TreeSet<>(orders.expectedSkus(orderId));
        Set<String> served = new TreeSet<>(orders.reservedSkus(orderId));

        if (expected.isEmpty()) {
            // GARDE-FOU, et il n'est pas theorique : « contient tous les articles attendus » est
            // trivialement VRAI quand il n'y en a aucun. Sans ce test, une commande sans ligne
            // passerait a PENDING_SHIPMENT des la premiere reservation venue, puis a COMPLETED,
            // et un OrderCompleted partirait pour une commande dont rien n'a ete servi.
            //
            // Une telle commande ne peut pas exister depuis P6-T5 (PlaceOrderRequest exige au
            // moins une ligne, et PlaceOrderService les ecrit dans la meme transaction) : la
            // rencontrer designe une ligne ANTERIEURE a cette tache, ou une incoherence. Dans les
            // deux cas, reessayer ne changera rien — la DLT est le bon endroit.
            throw new NonRetryableEventException(
                    "commande " + orderId + " sans aucune ligne en base : impossible de savoir"
                            + " combien d'articles elle attend, donc impossible de conclure"
                            + " qu'elle est servie");
        }

        if (!served.containsAll(expected)) {
            Set<String> missing = new TreeSet<>(expected);
            missing.removeAll(served);
            log.info("commande {} partiellement servie : {}/{} articles, manque {}",
                    orderId, served.size(), expected.size(), missing);
            // Sortie NORMALE, et c'est correct : le travail de ce record etait de noter son
            // article, et il est note. Le piege de CLAUDE.md §5 vise une sortie normale qui laisse
            // du travail NON fait ; il n'en reste aucun pour cet evenement.
            return Outcome.WAITING;
        }

        advance(saga, OrderStatus.PENDING_STOCK, OrderStatus.PENDING_SHIPMENT);
        log.info("commande {} entierement reservee au {}e article ({}, {}) : {} -> {}",
                orderId, served.size(), reserved.sku(), fresh ? "nouveau" : "deja connu",
                OrderStatus.PENDING_STOCK, OrderStatus.PENDING_SHIPMENT);
        return Outcome.ADVANCED;
    }

    @Transactional
    public Outcome onShipmentCreated(ShipmentCreated shipment) {
        OrderSaga saga = situation(shipment.orderId(), OrderStatus.PENDING_SHIPMENT,
                ShipmentCreated.TYPE);
        if (saga == null) {
            return Outcome.ALREADY_APPLIED;
        }

        advance(saga, OrderStatus.PENDING_SHIPMENT, OrderStatus.COMPLETED);

        // Meme transaction que le changement d'etat : une commande achevee dont l'evenement
        // manquerait serait une saga qui aboutit sans que personne ne l'apprenne, et il n'y a
        // aucun orchestrateur pour s'en apercevoir.
        OrderCompleted completed = OrderCompleted.causedBy(
                shipment.envelope(),
                saga.orderId(),
                saga.customerId(),
                shipment.shipmentId());

        // L'histoire de l'agregat, dans cette meme transaction. L'ordre des deux ecritures est
        // indifferent a l'atomicite — elles partagent la transaction — mais l'histoire vient
        // d'abord parce que l'outbox publie ce que l'histoire enregistre, et non l'inverse.
        history.record(saga.orderId(), completed);

        outbox.write(Topics.ORDER_EVENTS, completed);

        log.info("commande {} achevee par l'expedition {} : {} -> {}, OrderCompleted ecrit",
                saga.orderId(), shipment.shipmentId(),
                OrderStatus.PENDING_SHIPMENT, OrderStatus.COMPLETED);
        return Outcome.ADVANCED;
    }

    // --- la branche de compensation (§5) ---------------------------------------------------

    @Transactional
    public Outcome onPaymentDeclined(PaymentDeclined declined) {
        // §5.1 : aucune ressource n'a ete engagee, le stock n'a pas ete touche. C'est le chemin le
        // plus simple, et c'est pourquoi l'ordre des etapes compte — payer AVANT de reserver rend
        // ce chemin gratuit.
        return cancel(declined.orderId(), declined.envelope(), OrderStatus.PENDING_PAYMENT,
                PaymentDeclined.TYPE, OrderCancelled.PAYMENT_DECLINED,
                "paiement refuse : " + declined.reason());
    }

    @Transactional
    public Outcome onStockUnavailable(StockUnavailable unavailable) {
        // §5.2 : le paiement a ete autorise, il DOIT etre compense. Et pas de StockReleased a
        // demander ici : la reservation est tout ou rien (§6), donc quand une ligne manque, aucune
        // n'a ete posee.
        return cancel(unavailable.orderId(), unavailable.envelope(), OrderStatus.PENDING_STOCK,
                StockUnavailable.TYPE, OrderCancelled.STOCK_UNAVAILABLE,
                unavailable.sku() + " : " + unavailable.requested() + " demandes, "
                        + unavailable.available() + " disponibles");
    }

    /**
     * Annule la commande, depuis l'etat non terminal ou elle se trouve, et publie le fait.
     *
     * <p><b>Ce n'est pas la meme classification que {@link #situation}</b>, et c'est pour cela que
     * le code n'est pas partage : une reponse d'echec n'a pas d'etat « deja depasse ». Elle vise un
     * etat precis, et au-dela de cet etat elle est une <b>contradiction</b> — un refus de paiement
     * sur une commande deja payee, une rupture sur un article deja servi. Personne ne rendra
     * coherent en reessayant deux faits qui s'excluent : la DLT est le bon endroit, et bruyamment.
     *
     * <p>Le seul etat ou cette methode ne fait rien est {@code CANCELLED} lui-meme, et c'est le cas
     * <b>normal</b> d'une commande a plusieurs lignes : {@code inventory-service} publie un
     * {@code StockUnavailable} par article manquant, et il n'y a qu'une commande a annuler.
     */
    private Outcome cancel(String orderId,
                           EventEnvelope cause,
                           OrderStatus required,
                           String eventType,
                           String reason,
                           String detail) {
        OrderSaga saga = orders.lock(orderId).orElseThrow(() -> new NonRetryableEventException(
                "commande " + orderId + " inconnue de ce service : " + eventType
                        + " ne peut pas etre en avance, order-service ecrit la commande AVANT de"
                        + " publier OrderPlaced"));

        if (saga.status() == OrderStatus.CANCELLED) {
            log.info("commande {} deja CANCELLED : {} n'ajoute rien, aucune publication",
                    orderId, eventType);
            // Republier serait un DOUBLON METIER : un second OrderCancelled avec un autre eventId,
            // que l'idempotence des consumers ne saurait pas reconnaitre, donc n remboursements
            // demandes pour un seul paiement.
            return Outcome.ALREADY_APPLIED;
        }

        if (saga.status() == OrderStatus.COMPLETED) {
            throw new NonRetryableEventException(
                    "commande " + orderId + " deja COMPLETED : " + eventType + " voudrait annuler"
                            + " une commande expediee. Un etat terminal ne se rouvre jamais");
        }

        if (saga.status().rank() < required.rank()) {
            // Trop tot, et le desordre vaut aussi pour la branche d'echec : annuler ici laisserait
            // une commande annulee dont le paiement serait autorise juste apres, sans que personne
            // n'ait vu d'autorisation a defaire.
            log.warn("{} arrive trop tot pour la commande {} : etat {}, attendu {} — report",
                    eventType, orderId, saga.status(), required);
            throw new TransientProcessingException(
                    "commande " + orderId + " en " + saga.status() + " : " + eventType
                            + " attend " + required + ", on reessaiera");
        }

        if (saga.status().rank() > required.rank()) {
            throw new NonRetryableEventException(
                    "commande " + orderId + " en " + saga.status() + " : " + eventType
                            + " visait " + required + " — les deux faits s'excluent, reessayer ne"
                            + " les rendra pas coherents");
        }

        advance(saga, saga.status(), OrderStatus.CANCELLED);

        // Meme transaction que le changement d'etat : une commande annulee dont l'evenement
        // manquerait serait un client debite que plus rien ne rembourserait, et il n'y a aucun
        // orchestrateur pour s'en apercevoir.
        OrderCancelled cancelled = OrderCancelled.causedBy(
                cause, saga.orderId(), saga.customerId(), reason, detail);

        history.record(saga.orderId(), cancelled);

        outbox.write(Topics.ORDER_EVENTS, cancelled);

        // WARN et non ERROR : une commande annulee est un resultat metier, pas une panne. Mais pas
        // INFO non plus — c'est la ligne qu'on cherchera pour comprendre pourquoi un client n'a
        // jamais recu son colis.
        log.warn("commande {} annulee ({}) : {} -> {}, OrderCancelled ecrit — {}",
                saga.orderId(), reason, saga.status(), OrderStatus.CANCELLED, detail);
        return Outcome.ADVANCED;
    }

    /**
     * Verrouille la commande et classe l'evenement par rapport a son etat.
     *
     * @return l'agregat verrouille si la transition doit etre appliquee, {@code null} si
     *         l'evenement est une relivraison deja prise en compte
     * @throws NonRetryableEventException commande inconnue, ou etat terminal (voir plus bas)
     * @throws TransientProcessingException evenement arrive trop tot
     */
    private OrderSaga situation(String orderId, OrderStatus required, String eventType) {
        OrderSaga saga = orders.lock(orderId).orElseThrow(() -> new NonRetryableEventException(
                "commande " + orderId + " inconnue de ce service : " + eventType
                        + " ne peut pas etre en avance, order-service ecrit la commande AVANT de"
                        + " publier OrderPlaced"));

        if (saga.status() == OrderStatus.CANCELLED) {
            // §6.4 : ni ignorer — le client a peut-etre ete debite et personne ne le saurait —, ni
            // rouvrir : un etat terminal qui se rouvre n'est plus terminal, et le client a deja
            // recu son annulation. La seule reponse juste est de COMPENSER, et la compensation est
            // declenchee par OrderCancelled (ADR-004), deja publie a l'annulation. Republier le
            // serait un doublon metier ; refuser cette ressource arrivee trop tard est le
            // travail de P6-T7 (la memoire d'annulation chez les participants). En attendant,
            // la DLT est le bon endroit : visible, rejouable, pas perdu en silence.
            throw new NonRetryableEventException(
                    "commande " + orderId + " deja CANCELLED : " + eventType + " arrive apres un"
                            + " etat terminal : a compenser, pas a appliquer");
        }

        if (saga.status() == OrderStatus.COMPLETED || saga.status().rank() > required.rank()) {
            log.info("{} deja pris en compte pour la commande {} : etat {}, cet evenement visait {}",
                    eventType, orderId, saga.status(), required);
            return null;
        }

        if (saga.status().rank() < required.rank()) {
            // WHY WARN et non INFO : le systeme reessaiera, mais c'est bien un report. Et sans
            // cette ligne, le trajet par .retry-1 et .retry-2 n'apparaitrait nulle part —
            // spring-kafka ne l'annonce qu'en DEBUG (CLAUDE.md §5).
            log.warn("{} arrive trop tot pour la commande {} : etat {}, attendu {} — report",
                    eventType, orderId, saga.status(), required);
            throw new TransientProcessingException(
                    "commande " + orderId + " en " + saga.status() + " : " + eventType
                            + " attend " + required + ", on reessaiera");
        }

        return saga;
    }

    private void advance(OrderSaga saga, OrderStatus expected, OrderStatus next) {
        if (!orders.advance(saga.orderId(), expected, next)) {
            // Impossible tant que le verrou est tenu. Si cela arrive, c'est qu'un chemin de code
            // l'a perdu : echouer bruyamment vaut mieux qu'ecraser un etat.
            throw new IllegalStateException("transition " + expected + " -> " + next
                    + " refusee pour la commande " + saga.orderId()
                    + " : l'etat a change sous le verrou");
        }
    }
}
