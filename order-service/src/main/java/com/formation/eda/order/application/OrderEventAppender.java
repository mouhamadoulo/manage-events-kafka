package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.AppendOutcome;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

/**
 * Ecrit un evenement dans l'histoire de l'agregat, puis rafraichit la projection de lecture.
 *
 * <p>C'est le point unique par lequel {@code order_events} se remplit. Jusqu'ici la machinerie
 * d'event sourcing de la phase 8 existait entierement — append, repli, concurrence optimiste,
 * projection, photographies, upcasting — <b>sans qu'un seul evenement reel n'y entre</b> : la saga
 * ecrivait dans la table d'etat, et {@code GET /orders/{orderId}} rendait 404 pour toutes les
 * commandes. Ce service est la greffe.
 *
 * <h2>Ce qu'il n'est pas</h2>
 *
 * <p>Il ne remplace <b>ni</b> la table {@code orders}, <b>ni</b> l'outbox. La table d'etat reste
 * l'etat de travail de la saga : c'est elle que {@code lock()} verrouille, elle qui porte les
 * lignes et les reservations, et c'est sur elle que s'appuient les transitions gardees. L'outbox
 * reste le seul chemin de publication. L'histoire s'ajoute a cote, et c'est elle qui alimente
 * desormais le modele de lecture.
 *
 * <p>Consequence a connaitre, parce qu'elle est VISIBLE : la saga a des etats intermediaires
 * ({@code PENDING_STOCK}, {@code PENDING_SHIPMENT}) qu'aucun evenement de la commande ne porte.
 * La projection ne les voit donc pas, et une commande en cours de saga s'y lit
 * {@code PENDING_PAYMENT} jusqu'a son evenement terminal. Ce n'est pas un retard de projection :
 * c'est que ces etats ne sont pas des faits de l'agregat. Les rendre visibles demanderait d'en
 * faire des evenements a part entiere, ce qui touche ce que la saga publie.
 *
 * <h2>Les commandes qui n'ont pas d'histoire</h2>
 *
 * <p>Toute commande creee <b>avant</b> ce branchement n'a aucun {@code OrderPlaced} en base. Son
 * evenement terminal arrive donc sur une histoire vide, et il n'est <b>pas</b> ecrit — voir
 * {@link HistoryOutcome#SKIPPED_WITHOUT_HISTORY}. Ces commandes restent sans histoire, et la
 * lecture rend 404 pour elles, ce qu'elle faisait deja.
 *
 * <h2>Pourquoi la projection est appelee ICI, dans la meme transaction</h2>
 *
 * <p>Le choix inverse — projeter en differe, par un balayage — serait plus fidele a la coherence a
 * terme du pattern, et il a ete ecarte pour une raison precise : il n'existe <b>aucun curseur
 * fiable</b> sur cet event store. La colonne {@code recorded_at} vaut {@code now()}, c'est-a-dire
 * l'heure de DEBUT de transaction, donc deux evenements commites dans l'ordre peuvent la porter
 * dans l'ordre inverse — un balayage « depuis la derniere fois » sauterait des evenements en
 * silence. Projeter dans la transaction qui ecrit supprime la question.
 *
 * <p>Le prix est reel et il faut le nommer : un echec de projection annule l'ecriture de
 * l'histoire. C'est acceptable ici parce que la projection ne peut echouer que de deux facons —
 * une panne de base, qui doit de toute facon faire echouer l'ecriture, ou une histoire que
 * l'agregat refuse de replier, auquel cas c'est l'ECRITURE qui a eu tort et la refuser est le bon
 * comportement. Ce qui serait faux serait d'avaler l'exception : l'histoire serait ecrite et la
 * projection resterait sur l'etat d'avant, donc deux versions de la verite, sans un mot.
 */
public class OrderEventAppender {

    private static final Logger log = LoggerFactory.getLogger(OrderEventAppender.class);

    private final OrderEventStore events;
    private final OrderProjector projector;
    private final ObjectMapper mapper;

    public OrderEventAppender(OrderEventStore events, OrderProjector projector, ObjectMapper mapper) {
        this.events = events;
        this.projector = projector;
        this.mapper = mapper;
    }

    /**
     * Ajoute l'evenement a la fin de l'histoire de l'agregat, puis reprojette.
     *
     * <p>Idempotent : un evenement deja present rend {@link AppendOutcome#DUPLICATE} sans rien
     * ecrire, et reprojette quand meme.
     *
     * @return {@link AppendOutcome#APPENDED} si l'histoire a grandi, {@link AppendOutcome#DUPLICATE}
     *         s'il s'agit d'un rejeu
     */
    public HistoryOutcome record(String aggregateId, DomainEvent event) {
        requireTransaction(aggregateId, event);

        UUID eventId = event.envelope().eventId();
        if (events.contains(aggregateId, eventId)) {
            // Rejeu. On reprojette quand meme : c'est peut-etre la projection, et non l'append,
            // qui avait manque le premier passage — et une projection manquante ne se repare
            // jamais toute seule, la garde monotone ne reecrivant que sur une version plus haute.
            projector.project(aggregateId);
            log.debug("evenement {} deja present dans l'histoire de {}, rien ajoute",
                    event.eventType(), aggregateId);
            return HistoryOutcome.ALREADY_RECORDED;
        }

        long last = events.lastSequence(aggregateId);
        if (last == 0 && !(event instanceof OrderPlaced)) {
            // Voir HistoryOutcome.SKIPPED_WITHOUT_HISTORY pour le raisonnement complet. En deux
            // mots : ecrire cet evenement en sequence 1 dirait que la commande a commence par
            // s'achever, et rendrait l'agregat definitivement illisible.
            log.warn("commande {} sans histoire : {} n'est pas ecrit dans l'event store, car il en"
                            + " deviendrait la sequence 1 et le repli refuserait l'agregat. La"
                            + " commande est anterieure au branchement de l'ecriture ; son etat et"
                            + " son outbox, eux, sont a jour.",
                    aggregateId, event.eventType());
            return HistoryOutcome.SKIPPED_WITHOUT_HISTORY;
        }

        AppendOutcome appended = events.appendOrConflict(new OrderEventRecord(
                aggregateId,
                last + 1,
                event.envelope().eventType(),
                eventId,
                event.envelope().occurredAt(),
                mapper.writeValueAsString(event)));

        // Volontairement APRES l'append, et dans la meme transaction : la projection se calcule
        // sur l'histoire qui vient d'etre ecrite, visible dans cette transaction.
        projector.project(aggregateId);

        return appended == AppendOutcome.APPENDED
                ? HistoryOutcome.RECORDED
                : HistoryOutcome.ALREADY_RECORDED;
    }

    /**
     * WHY ce garde-fou plutot que {@code @Transactional(propagation = MANDATORY)} : les tests
     * unitaires de ce depot construisent les services au {@code new}, donc <b>sans proxy Spring</b>
     * — une annotation de propagation n'y serait jamais evaluee, et le garde-fou se presenterait
     * comme verifie sans l'etre. Interroger le gestionnaire de synchronisation marche dans les deux
     * mondes, et un test l'exerce.
     *
     * <p>Ce qu'il empeche : appeler ce service hors transaction ecrirait l'histoire dans la sienne,
     * l'etat dans une autre, et l'outbox dans une troisieme. Les trois pourraient alors diverger
     * sans qu'aucune erreur n'apparaisse — c'est exactement la perte que l'outbox transactionnel
     * existe pour empecher, et qu'un appel mal place reintroduirait a cote d'elle.
     */
    private static void requireTransaction(String aggregateId, DomainEvent event) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    ("ecriture de %s pour %s hors transaction : l'histoire, l'etat et l'outbox se"
                            + " retrouveraient dans trois transactions distinctes, donc susceptibles"
                            + " de diverger sans aucune erreur.")
                            .formatted(event.eventType(), aggregateId));
        }
    }
}
