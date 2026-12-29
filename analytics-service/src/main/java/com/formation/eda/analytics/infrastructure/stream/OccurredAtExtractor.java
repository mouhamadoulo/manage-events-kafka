package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.DomainEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Le temps des fenetres est l'{@code occurredAt} de l'enveloppe : du <b>temps d'evenement</b>,
 * pas du temps de traitement.
 *
 * <p><b>Ce que change ce choix, et pourquoi il n'est pas cosmetique.</b> Par defaut, Streams
 * prend le timestamp du record Kafka — pose par le PRODUCTEUR a l'envoi, ou par le broker selon
 * {@code message.timestamp.type}. Dans ce depot, un evenement nait en base (outbox) et n'est
 * publie qu'au tour de polling suivant : le timestamp du record est donc l'heure de PUBLICATION,
 * qui peut suivre de plusieurs secondes — et de bien plus si l'outbox a pris du retard ou si un
 * etage de retry s'en est mele. Agreger la-dessus mesurerait le debit du publisher, pas
 * l'activite commerciale.
 *
 * <p><b>Ce que le temps d'evenement ne donne PAS : un rejeu reproductible.</b> C'est la
 * conclusion qu'on en tire naturellement, et elle est fausse. Le <i>stream time</i> avance bien
 * avec les donnees et non avec l'horloge murale — mais il avance par le MAXIMUM vu, et il ne
 * recule jamais. Une fenetre est fermee des que le stream time depasse sa fin plus la grace, et
 * tout record plus ancien est alors <b>ecarte</b>.
 *
 * <p>Mesure faite sur ce depot (P9-T2), en rejouant {@code shop.order.events.v1} depuis le
 * debut : <b>83 records ecartes</b> sur 31 evenements, {@code Skipping record for expired
 * window}, et un changelog reste a zero. La raison est que l'agregation groupe par devise, donc
 * passe par un topic de REPARTITION : les records y sont reecrits dans l'ordre de TRAITEMENT des
 * trois partitions sources, pas dans l'ordre de leurs {@code occurredAt}. Les horodatages y
 * zigzaguent donc sur toute l'etendue de l'historique — une semaine ici — et le stream time,
 * tire par le plus recent, ferme les fenetres des plus anciens. L'ecart constate allait jusqu'a
 * <b>5,3 jours</b>.
 *
 * <p>Autrement dit : le temps d'evenement rend l'agregation juste pour un flux VIVANT, dont les
 * evenements arrivent a peu pres dans l'ordre. Il ne reconstitue pas le passe. Reconstituer
 * demanderait de rejouer dans l'ordre des {@code occurredAt} — ce que Kafka ne garantit qu'au
 * sein d'une partition — ou une grace de la taille de l'historique, ce qui n'est plus un reglage
 * metier mais un aveu. C'est le sujet de P9-T9, et la raison pour laquelle le rejeu de cette
 * topologie se verifie sur des evenements FRAIS.
 *
 * <p>Le pire reste la discretion du mecanisme : l'abandon est journalise en WARN sous le logger
 * {@code KStreamWindowAggregate}, que personne ne surveille, et l'agregat qui en resulte est
 * simplement plus petit — jamais faux, jamais absent, juste incomplet. Rien ne distingue « peu de
 * ventes » de « beaucoup de records ecartes ».
 */
public class OccurredAtExtractor implements TimestampExtractor {

    private static final Logger log = LoggerFactory.getLogger(OccurredAtExtractor.class);

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        // WHY aucune verification de nullite sur occurredAt : EventEnvelope la refuse deja a la
        // construction, et un evenement desserialise passe par ce meme constructeur canonique.
        // La revalider ici donnerait du code mort ayant l'apparence d'une precaution — et un
        // repli silencieux la ou le contrat garantit deja la valeur. OccurredAtExtractorTest
        // fige cet invariant.
        if (record.value() instanceof DomainEvent event) {
            return event.envelope().occurredAt().toEpochMilli();
        }

        // WHY le temps de la PARTITION et non -1 : rendre une valeur negative fait lever Streams
        // et arrete le thread. Rendre partitionTime laisse le record passer sans faire RECULER le
        // stream time, ce qui est le comportement documente pour un timestamp indisponible. Le cas
        // est anormal ici — tombstone sur un topic en retention par duree, ou valeur d'un autre
        // type — donc il se journalise.
        log.warn("[streams] pas d'occurredAt sur {}-{} offset {} : repli sur le temps de la "
                        + "partition ({})",
                record.topic(), record.partition(), record.offset(), partitionTime);
        return partitionTime;
    }
}
