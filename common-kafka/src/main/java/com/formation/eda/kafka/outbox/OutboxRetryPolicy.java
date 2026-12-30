package com.formation.eda.kafka.outbox;

import org.apache.kafka.common.errors.RetriableException;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Ce qui distingue un échec que le temps répare d'un échec que le temps n'arrangera pas.
 *
 * <p><b>Le défaut que cette classe supprime.</b> Jusqu'en P11-T7, {@link OutboxQuarantine}
 * comptait tous les échecs de la même façon : au dixième, la ligne passait en quarantaine et son
 * agrégat était arrêté. L'expérience de panne a mesuré ce que cela vaut face à un broker coupé —
 * {@code POST /orders} répond <b>202 en 41 ms</b>, et l'{@code OrderPlaced} part en quarantaine
 * <b>22,7 s</b> plus tard, sur un {@code TimeoutException: Topic shop.order.events.v1 not present
 * in metadata}. La quarantaine arrêtant l'agrégat, l'{@code OrderCancelled} écrit ensuite par le
 * balayage d'expiration restait bloqué derrière : la commande était annulée en base, et personne
 * en aval n'en savait rien. Un redémarrage roulant de broker dure plus de 23 s.
 *
 * <p><b>La frontière n'est pas inventée.</b> C'est celle de Kafka :
 * {@link RetriableException}. Hiérarchie vérifiée au bytecode (kafka-clients 4.4.0) :
 * {@code TimeoutException} en hérite directement ; {@code InvalidMetadataException} en hérite par
 * {@code RefreshRetriableException}, ce qui couvre {@code NetworkException},
 * {@code UnknownTopicOrPartitionException} et {@code NotLeaderOrFollowerException}. À l'inverse
 * {@code SerializationException} descend de {@code KafkaException}, et
 * {@code RecordTooLargeException} comme {@code TopicAuthorizationException} de
 * {@code ApiException} : un payload hors contrat, un record trop gros ou une autorisation refusée
 * ne se réparent pas en attendant, et gardent donc leur budget de tentatives.
 *
 * <p><b>Pourquoi toute la chaîne, et non la seule racine.</b> Le chemin réel passe par le
 * {@code CompletableFuture} du producteur, donc par {@code CompletionException} puis
 * {@code ExecutionException} ; et un sérialiseur Confluent peut envelopper un timeout du Schema
 * Registry dans une exception qui, elle, n'est pas retriable. Ne regarder que la racine, ou que
 * le sommet, rate l'un ou l'autre de ces deux cas.
 *
 * <p><b>Ce que l'on accepte en échange.</b> Une ligne dont l'échec est retriable ne passera
 * <b>jamais</b> en quarantaine, même si la cause ne disparaît jamais (un topic supprimé, avec
 * {@code auto.create.topics.enable=false}, rend un {@code UnknownTopicOrPartitionException}
 * éternel). C'est délibéré : l'outbox existe pour ne pas perdre d'événement, et une ligne en
 * attente est récupérable là où une ligne en quarantaine demande une intervention. Le signalement
 * passe donc entièrement par l'indicateur de santé {@code outbox} et l'alerte
 * {@code EdaOutboxStuck}, tous deux câblés en phase 11 et tous deux fondés sur l'âge de la plus
 * vieille ligne en attente — c'est un transfert de responsabilité du code vers l'exploitation,
 * assumé comme tel.
 */
public final class OutboxRetryPolicy {

    private OutboxRetryPolicy() {
    }

    /**
     * {@code true} si une cause quelconque de la chaîne est retriable au sens de Kafka.
     *
     * <p>Le parcours est borné par un garde contre les cycles : une exception dont la cause est
     * elle-même existe, et sans ce garde le parcours tournerait à l'infini <b>dans le chemin
     * d'échec</b>, donc le polling de l'outbox se figerait sans un mot.
     */
    public static boolean isTransient(Throwable cause) {
        Throwable lent = cause;
        Throwable rapide = cause;
        while (rapide != null) {
            if (rapide instanceof RetriableException) {
                return true;
            }
            rapide = rapide.getCause();
            if (rapide instanceof RetriableException) {
                return true;
            }
            rapide = rapide == null ? null : rapide.getCause();
            lent = lent.getCause();
            if (rapide != null && rapide == lent) {
                return false;
            }
        }
        return false;
    }

    /**
     * Délai avant la prochaine tentative : {@code base × 2^(attempts-1)}, plafonné, plus un jitter.
     *
     * @param attempts nombre d'échecs déjà enregistrés pour cette ligne, 0 avant le premier
     * @param jitterMillis amplitude du tirage, 0 pour un délai déterministe (tests)
     */
    public static Duration backoff(int attempts, Duration base, Duration plafond, long jitterMillis) {
        int puissance = Math.max(0, attempts - 1);
        // WHY le plafond AVANT le décalage : 1 << 40 déborde l'int, et un long décalé de 64
        // revient à ne pas décaler du tout (la JVM prend le décalage modulo 64) — donc un
        // débordement rendrait ici un délai PLUS COURT, ce qui est exactement l'inverse de
        // l'effet recherché, et sans aucune erreur.
        long millis;
        if (puissance >= 62) {
            millis = plafond.toMillis();
        } else {
            long facteur = 1L << puissance;
            millis = facteur > plafond.toMillis() / Math.max(1, base.toMillis())
                    ? plafond.toMillis()
                    : Math.min(plafond.toMillis(), base.toMillis() * facteur);
        }
        if (jitterMillis > 0) {
            long tirage = ThreadLocalRandom.current().nextLong(-jitterMillis, jitterMillis + 1);
            // Le délai reste strictement positif : un report nul ferait réessayer dans la foulée,
            // donc annulerait le report pour la ligne qui en a le plus besoin.
            millis = Math.max(1, millis + tirage);
        }
        return Duration.ofMillis(millis);
    }
}
