package com.formation.eda.events;

import com.formation.eda.events.order.OrderPlaced;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le registre qui permet de reconstituer un evenement depuis l'outbox : le payload JSON ne dit
 * pas quelle classe construire, seul l'{@code event_type} le dit.
 */
class EventTypeRegistryTest {

    private final EventTypeRegistry registry = EventTypeRegistry.standard();

    @Test
    @DisplayName("un type declare resout vers sa classe")
    void aDeclaredTypeResolvesToItsClass() {
        assertThat(registry.classFor("OrderPlaced")).contains(OrderPlaced.class);
    }

    @Test
    @DisplayName("un type inconnu rend vide, et ne leve pas")
    void anUnknownTypeResolvesToEmpty() {
        // Un deploiement plus ancien, ou une v2 ecrite par une version plus recente : la ligne
        // doit partir en quarantaine, pas faire lever la boucle de polling et bloquer tous les
        // autres agregats.
        assertThat(registry.classFor("OrderShippedV7")).isEmpty();
        assertThat(registry.classFor(null)).isEmpty();
    }

    @Test
    @DisplayName("le type declare est l'eventType du contrat, pas le nom de classe")
    void theDeclaredTypeIsTheContractEventTypeNotTheClassName() {
        // Renommer la classe Java ne doit pas casser la relecture des lignes deja ecrites.
        assertThat(registry.classFor(OrderPlaced.TYPE)).contains(OrderPlaced.class);
    }
}
