package com.formation.eda.events;

import com.formation.eda.events.fraud.FraudSuspected;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.payment.PaymentRefunded;

import java.util.Map;
import java.util.Optional;

/**
 * Correspondance {@code eventType} vers classe Java.
 *
 * <p>Le payload stocke dans l'outbox est du JSON : il dit ce que l'evenement contient, pas
 * quelle classe construire pour le relire. Seul l'{@code event_type} le dit, et c'est pour
 * cela qu'il est une colonne a part.
 *
 * <p>WHY declare explicitement et non par scan du classpath : le contrat ne doit pas dependre
 * de ce qui se trouve sur le classpath au moment du demarrage. Un scan rendrait la relecture
 * d'une ligne tributaire d'un jar present ou absent, et un renommage de package changerait
 * silencieusement ce qui est relisible.
 *
 * <p>WHY la cle est l'{@code eventType} du contrat et non le nom de classe : renommer la classe
 * Java ne doit pas casser la relecture des lignes deja ecrites. C'est la meme raison qui fait
 * que {@code OrderPlaced.TYPE} existe depuis la phase 1.
 *
 * <p>La phase 8 (P8-T8, upcasting v1 vers v2) etendra ce registre : une meme classe pourra
 * avoir plusieurs versions de contrat, et c'est ici que la correspondance vivra.
 */
public final class EventTypeRegistry {

    private final Map<String, Class<? extends DomainEvent>> types;

    private EventTypeRegistry(Map<String, Class<? extends DomainEvent>> types) {
        this.types = Map.copyOf(types);
    }

    /**
     * Le registre du projet. Une ligne par type d'evenement publie.
     *
     * <p>WHY un seul registre pour tous les services, et non un par service : la table est lue
     * par le publisher d'outbox, qui doit savoir reconstruire <b>ce que ce service a ecrit</b>.
     * Un type absent met la ligne en quarantaine immediate (P5-T5), donc oublier d'inscrire un
     * nouvel evenement ici arrete l'agregat qui l'a produit. Un registre par service rendrait cet
     * oubli local et plus difficile a voir ; un registre commun le rend visible par un test.
     */
    public static EventTypeRegistry standard() {
        // WHY ofEntries et non Map.of : ce dernier plafonne a DIX paires, et le registre y
        // etait exactement. Ajouter FraudSuspected (P9-T5) ne compilait plus, sur une erreur de
        // resolution de surcharge qui ne nomme pas la limite.
        return new EventTypeRegistry(Map.ofEntries(
                Map.entry(OrderPlaced.TYPE, OrderPlaced.class),
                Map.entry(PaymentAuthorized.TYPE, PaymentAuthorized.class),
                Map.entry(PaymentDeclined.TYPE, PaymentDeclined.class),
                Map.entry(StockReserved.TYPE, StockReserved.class),
                Map.entry(StockUnavailable.TYPE, StockUnavailable.class),
                Map.entry(ShipmentCreated.TYPE, ShipmentCreated.class),
                Map.entry(OrderCompleted.TYPE, OrderCompleted.class),
                Map.entry(OrderCancelled.TYPE, OrderCancelled.class),
                Map.entry(PaymentRefunded.TYPE, PaymentRefunded.class),
                Map.entry(StockReleased.TYPE, StockReleased.class),
                Map.entry(FraudSuspected.TYPE, FraudSuspected.class),
                Map.entry(StockStateChanged.TYPE, StockStateChanged.class)));
    }

    public static EventTypeRegistry of(Map<String, Class<? extends DomainEvent>> types) {
        return new EventTypeRegistry(types);
    }

    /**
     * @return la classe a construire, ou vide si ce type est inconnu de ce deploiement.
     *
     * <p>Rend vide plutot que de lever : un type inconnu est une ligne a mettre en quarantaine,
     * pas une raison de faire echouer la boucle de polling et de bloquer tous les autres
     * agregats.
     */
    public Optional<Class<? extends DomainEvent>> classFor(String eventType) {
        return Optional.ofNullable(eventType).map(types::get);
    }
}
