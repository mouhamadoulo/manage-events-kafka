package com.formation.eda.kafka.observability;

import io.micrometer.observation.ObservationRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * Rend observable un {@link KafkaTemplate} ou un conteneur <b>construit a la main</b> (P11-T4).
 *
 * <p><b>Le defaut que cette classe existe pour empecher.</b> {@code
 * spring.kafka.template.observation-enabled: true} ne vaut que pour le template que Boot
 * construit lui-meme. Ce depot en batit trois autres — celui de l'outbox, celui de la DLT et
 * celui de la DLT en octets bruts — et aucun ne lit cette propriete. Or c'est par l'outbox que
 * passe <b>chaque</b> evenement metier : sans ce cablage, le seul chemin de publication du
 * domaine serait le seul a ne poser aucun {@code traceparent}, et la saga n'aurait pas de trace
 * du tout, alors que les six services seraient parfaitement instrumentes. C'est le meme oubli
 * qu'en P11-T1 sur les metriques, a un detail pres qui le rend pire : une metrique absente se
 * voit sur un tableau de bord, une trace absente ressemble a une trace qui n'a rien a dire.
 *
 * <p><b>Et les deux appels sont necessaires.</b> {@code setObservationEnabled(true)} seul laisse
 * le template sur {@code ObservationRegistry.NOOP} : l'observation est « activee » et ne produit
 * rien. Les deux setters existent separement (verifie par {@code javap}), donc l'oubli du second
 * compile, demarre et se tait.
 */
public final class TemplateObservability {

    private TemplateObservability() {
    }

    /**
     * Active l'observation sur un template construit a la main, si un registre existe.
     *
     * <p>{@code ObjectProvider} et non injection directe : {@code common-kafka} ne doit pas
     * exiger le tracing pour demarrer — un service qui n'a pas de registre garde un template
     * qui fonctionne, simplement muet.
     */
    public static void enable(KafkaTemplate<?, ?> template,
            ObjectProvider<ObservationRegistry> observationRegistries) {
        ObservationRegistry registry = observationRegistries.getIfAvailable();
        if (registry != null) {
            template.setObservationRegistry(registry);
            template.setObservationEnabled(true);
        }
    }

    /** Idem pour un conteneur de listener construit a la main. */
    public static void enable(ContainerProperties containerProperties,
            ObjectProvider<ObservationRegistry> observationRegistries) {
        ObservationRegistry registry = observationRegistries.getIfAvailable();
        if (registry != null) {
            containerProperties.setObservationRegistry(registry);
            containerProperties.setObservationEnabled(true);
        }
    }
}
