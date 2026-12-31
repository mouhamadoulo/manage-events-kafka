package com.formation.eda.kafka.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;

/**
 * Fait traverser le contexte de trace a travers un decouplage temporel (P11-T4).
 *
 * <p><b>Le probleme, en une phrase.</b> L'outbox existe pour decoupler l'ecriture de la
 * publication ; la trace existe pour les raccorder. Le rejeu depuis la DLT pose exactement la
 * meme question, a une echelle de temps plus grande encore — d'ou une classe dans
 * {@code observability} et non dans {@code outbox}, bien que l'outbox soit son cas fondateur. La ligne est ecrite dans la transaction
 * metier, sous le span du cas d'usage ; elle est publiee plus tard, dans un thread de
 * {@code @Scheduled} ou aucun span n'est actif. Le contexte ne peut donc pas voyager par le
 * thread : il voyage par la <b>table</b>.
 *
 * <p><b>Ce que cela rend visible, et qu'aucune metrique ne montre.</b> Le span de publication
 * commence apres la fin du span metier, et la trace affiche donc un <i>trou</i> entre les deux :
 * c'est exactement le delai de l'outbox, lisible commande par commande. Un retard de publication
 * cesse d'etre une jauge agregee pour devenir une barre que l'on voit.
 *
 * <p><b>Pourquoi un parent et non un lien.</b> OpenTelemetry a des {@code Link} pour relier des
 * traces distinctes, et c'est la reponse habituelle a « le parent est deja termine ». Ici le
 * parent n'est pas une autre trace : c'est la meme affaire, poursuivie plus tard. Un lien
 * donnerait N traces reliees deux a deux — a lire, cela n'est pas une saga. Un parent termine
 * est parfaitement legal : rien dans la specification n'exige qu'il soit encore ouvert.
 */
public class TracePropagation {

    /** Le seul nom de header en jeu, pose par le propagateur W3C de Micrometer. */
    static final String TRACEPARENT = "traceparent";

    private final Tracer tracer;
    private final Propagator propagator;

    /**
     * @param tracer     {@code null} quand le service n'a pas de tracing : tout devient alors
     *                   muet, et l'outbox continue de fonctionner. {@code common-kafka} ne doit
     *                   pas exiger le tracing pour demarrer.
     * @param propagator idem.
     */
    public TracePropagation(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * Une propagation qui ne fait rien, pour les tests qui n'ont pas de tracing.
     *
     * <p>WHY une fabrique NOMMEE plutot qu'un constructeur a deux arguments sur
     * {@link OutboxWriter} : un constructeur court serait le chemin le plus facile, donc celui
     * qu'un code de production finirait par emprunter — et la propagation disparaitrait sans
     * qu'une ligne ne change, ce qui est precisement le genre de panne muette que ce depot
     * traque. Ici l'absence de tracing doit s'ecrire, et se lit a l'appel.
     */
    public static TracePropagation disabled() {
        return new TracePropagation(null, null);
    }

    /**
     * Le {@code traceparent} du span actif, ou {@code null}.
     *
     * <p>Rendre {@code null} plutot qu'une chaine vide n'est pas un detail : c'est le meme
     * contrat que le {@code causationId} absent (cf. {@code EventHeaders}). « Pas de trace » et
     * « trace inconnue » ne sont pas la meme chose, et une colonne vide se lirait comme la
     * seconde.
     */
    public String currentTraceparent() {
        if (tracer == null || propagator == null) {
            return null;
        }
        Span current = tracer.currentSpan();
        if (current == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(current.context(), carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    /**
     * Execute la publication sous le contexte capture a l'ecriture.
     *
     * <p>Sans {@code traceparent} — ligne anterieure a P11-T4, ou trace non echantillonnee — la
     * publication est executee telle quelle : elle produira son propre span racine, ce qui est
     * la verite de ce qu'on sait d'elle.
     */
    public void publishWithin(String traceparent, Runnable publication) {
        publishWithin(traceparent, "outbox publish", publication);
    }

    /**
     * Idem, en nommant le span — pour une publication qui n'est pas celle de l'outbox.
     *
     * @param spanName ce que le span represente, par exemple {@code "dlt replay"}.
     */
    public void publishWithin(String traceparent, String spanName, Runnable publication) {
        if (tracer == null || propagator == null || traceparent == null) {
            publication.run();
            return;
        }
        Map<String, String> carrier = Map.of(TRACEPARENT, traceparent);
        // extract() rend un Span.Builder DEJA parente par le contexte extrait. Le nommer ici
        // plutot que de laisser le template s'en charger : ce span porte le temps passe dans
        // l'outbox, que le span d'envoi Kafka ne mesure pas.
        Span publishSpan = propagator.extract(carrier, Map::get)
                .name(spanName)
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(publishSpan)) {
            publication.run();
        } catch (RuntimeException failure) {
            publishSpan.error(failure);
            throw failure;
        } finally {
            publishSpan.end();
        }
    }

    /** Le contexte actif, pour les tests qui veulent comparer des identifiants de trace. */
    TraceContext currentContext() {
        Span current = tracer == null ? null : tracer.currentSpan();
        return current == null ? null : current.context();
    }
}
