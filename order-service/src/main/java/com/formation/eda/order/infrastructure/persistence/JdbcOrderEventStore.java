package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.AppendOutcome;
import com.formation.eda.order.domain.OptimisticConcurrencyException;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.List;
import java.util.UUID;

/**
 * L'event store sur Postgres.
 *
 * <p><b>WHY du JDBC et non JPA.</b> Les deux instructions de ce fichier font chacune une chose que
 * l'entite ne donne pas : un {@code on conflict ... do nothing} dont le <b>nombre de lignes est la
 * reponse</b>, et un {@code ?::jsonb} que le mapping ne sait pas exprimer sans type personnalise.
 * Les cacher derriere un repository ajouterait deux indirections pour masquer deux instructions
 * SQL qui disent exactement ce qu'elles font.
 */
public class JdbcOrderEventStore implements OrderEventStore {

    /**
     * WHY {@code on conflict (aggregate_id, sequence) do nothing} et non un {@code insert} nu : au
     * rejeu, reecrire un evenement deja stocke est le cas <b>normal</b>, et une exception ferait
     * annuler la transaction de l'appelant pour une situation ordinaire.
     *
     * <p>L'arbitre nomme ici est la cle primaire, et c'est le <b>seul</b> index unique de la table.
     * Une seconde contrainte unique — par exemple sur {@code event_id} — ferait lever cette
     * instruction sous concurrence au lieu de ne rien faire, et le defaut serait invisible en
     * sequentiel (CLAUDE.md §5, paye sur {@code shipment}). {@code OrderEventStoreIT} tient cet
     * invariant, en comptant les index UNIQUE de la table et en ecrivant a 8 threads.
     *
     * <p>PIEGE jsonb : sans le {@code ?::jsonb}, l'insert echoue sur « column is of type jsonb but
     * expression is of type character varying ».
     */
    private static final String APPEND = """
            insert into order_events
                   (aggregate_id, sequence, event_type, event_id, occurred_at, payload)
            values (?, ?, ?, ?, ?, ?::jsonb)
            on conflict (aggregate_id, sequence) do nothing
            """;

    /**
     * L'{@code order by sequence} n'est pas decoratif : l'histoire d'un agregat n'a de sens que
     * dans l'ordre, et Postgres ne promet aucun ordre sans lui — pas meme celui de la cle primaire,
     * quoi qu'en laisse croire le plan d'execution du moment.
     */
    private static final String LOAD_FROM = """
            select aggregate_id, sequence, event_type, event_id, occurred_at, payload
              from order_events
             where aggregate_id = ?
               and sequence > ?
             order by sequence
            """;

    private static final String LOAD = """
            select aggregate_id, sequence, event_type, event_id, occurred_at, payload
              from order_events
             where aggregate_id = ?
             order by sequence
            """;

    /**
     * {@code coalesce(max(...), 0)} plutot qu'un {@code Optional} cote Java : un agregat neuf rend
     * alors 0, et « la prochaine sequence est {@code lastSequence + 1} » reste vrai sans cas
     * particulier. Un {@code max()} sur un ensemble vide rend {@code null}, pas 0 — c'est le
     * {@code coalesce} qui fait le travail, et l'oublier donnerait un {@code NullPointerException}
     * au premier evenement d'une commande, donc sur le chemin le plus frequent.
     */
    private static final String LAST_SEQUENCE = """
            select coalesce(max(sequence), 0)
              from order_events
             where aggregate_id = ?
            """;

    /**
     * La <b>lecture de controle</b> de P8-T3 : qui occupe cette sequence ?
     *
     * <p>Elle n'est faite qu'apres un {@code append} infructueux, et uniquement pour repondre a la
     * question « le meme evenement, ou un autre ? ». Elle ne verrouille rien et n'a pas a le faire :
     * la decision est deja prise par la cle primaire, on ne fait que la lire.
     */
    /**
     * L'evenement est-il deja dans l'histoire, A N'IMPORTE QUELLE SEQUENCE ?
     *
     * <p>Pas d'index dedie sur {@code event_id}, et c'est une decision : une contrainte unique
     * serait un SECOND arbitre sur cette table, ce qui ferait LEVER le {@code on conflict do
     * nothing} de l'append sous concurrence au lieu de le resoudre — le piege paye en phase 6 sur
     * {@code shipment}. La clause porte donc sur {@code aggregate_id}, qui est la premiere colonne
     * de la cle primaire : Postgres parcourt les quelques lignes de cet agregat, et il y en a trois
     * au plus dans ce domaine.
     */
    private static final String CONTAINS = """
            select exists (
                select 1
                  from order_events
                 where aggregate_id = ?
                   and event_id = ?
            )
            """;

    private static final String STORED_EVENT_ID = """
            select event_id
              from order_events
             where aggregate_id = ?
               and sequence = ?
            """;

    /**
     * Le balayage des agregats, pour une reconstruction complete (P8-T6).
     *
     * <p>{@code distinct} sur une colonne non indexee a elle seule : c'est un parcours de toute la
     * table, et il n'y a pas moyen de faire mieux — Postgres ne sait pas parcourir un index en
     * sautant les doublons (pas de <i>loose index scan</i>). L'index de rejeu
     * {@code (recorded_at, aggregate_id, sequence)} ne sert donc PAS cette requete. C'est accepte :
     * une reconstruction est, par nature, une operation qui lit tout.
     *
     * <p>L'{@code order by} n'est pas decoratif non plus : il rend deux reconstructions successives
     * comparables, et un rapport d'echec lisible.
     */
    private static final String AGGREGATE_IDS = """
            select distinct aggregate_id
              from order_events
             order by aggregate_id
             limit ?
            """;

    private final JdbcClient jdbc;

    public JdbcOrderEventStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean append(OrderEventRecord event) {
        return jdbc.sql(APPEND)
                .param(event.aggregateId())
                .param(event.sequence())
                .param(event.eventType())
                .param(event.eventId())
                .param(Timestamp.from(event.occurredAt()))
                .param(event.payload())
                .update() == 1;
    }

    @Override
    public AppendOutcome appendOrConflict(OrderEventRecord event) {
        // WHY ce controle de trou AVANT l'ecriture, et pourquoi une lecture non atomique suffit.
        // Il n'attrape pas une course : il attrape un DEFAUT D'APPELANT. Sous concurrence, deux
        // ecrivains qui visent tous deux v+1 ont lu la meme borne et passent tous deux ce
        // controle — c'est la cle primaire qui tranche ensuite, et c'est son travail. Un ecrivain
        // en retard (la borne a grossi depuis sa lecture) vise une sequence PLUS PETITE que la
        // borne a jour : il passe donc ce controle aussi, et bute sur la cle primaire. Autrement
        // dit ce controle ne peut jamais refuser a tort — seulement refuser un appelant qui vise
        // au-dela du prochain rang, ce qu'aucune course ne produit.
        long last = lastSequence(event.aggregateId());
        if (event.sequence() > last + 1) {
            throw new IllegalArgumentException(
                    "histoire de %s : ecrire en sequence %d laisserait un trou (derniere sequence : %d). La prochaine lecture refuserait de replier cet agregat."
                            .formatted(event.aggregateId(), event.sequence(), last));
        }

        if (append(event)) {
            return AppendOutcome.APPENDED;
        }

        // L'ecriture n'a rien fait : la sequence etait prise. Par le MEME evenement, ou par un
        // autre ? C'est toute la question, et seule la relecture de l'event_id y repond.
        UUID stored = storedEventId(event.aggregateId(), event.sequence());
        if (event.eventId().equals(stored)) {
            return AppendOutcome.DUPLICATE;
        }

        // CE QUI REND LA RELECTURE FIABLE, et ce n'est pas evident : quand une insertion
        // concurrente NON COMMITEE occupe la cle, `on conflict do nothing` n'echoue pas et ne la
        // saute pas — il ATTEND que l'autre transaction se termine, pour savoir si le conflit est
        // reel (mesure dans OptimisticConcurrencyIT : l'appel reste bloque tant que la transaction
        // tient). Donc au moment ou l'on arrive ici, plus aucune ecriture concurrente sur cette
        // cle n'est en vol : si l'instruction n'a rien fait, la ligne en place est COMMITEE et
        // visible. Un `stored` nul est donc, en principe, impossible.
        //
        // On conclut quand meme au conflit dans ce cas plutot que de supposer un doublon : la
        // seule chose qui pourrait l'expliquer serait une suppression — que ce port n'offre pas —
        // et le cout de l'erreur n'est pas symetrique. Un conflit de trop fait relire et redecider
        // l'appelant ; un doublon de trop lui fait croire que son travail est fait, et la decision
        // est perdue sans un mot.
        //
        // Contrepartie de cette attente, a avoir en tete : le controle « optimiste » ne l'est pas
        // au niveau de la ligne. Deux ecrivains du MEME agregat se serialisent dans la base, et le
        // chemin d'ecriture etant transactionnel, le second attend la transaction du premier.
        throw new OptimisticConcurrencyException(event.aggregateId(), event.sequence());
    }

    @Override
    public boolean contains(String aggregateId, UUID eventId) {
        return Boolean.TRUE.equals(jdbc.sql(CONTAINS)
                .param(aggregateId)
                .param(eventId)
                .query(Boolean.class)
                .single());
    }

    private UUID storedEventId(String aggregateId, long sequence) {
        return jdbc.sql(STORED_EVENT_ID)
                .param(aggregateId)
                .param(sequence)
                .query(UUID.class)
                .optional()
                .orElse(null);
    }

    @Override
    public List<OrderEventRecord> load(String aggregateId) {
        return jdbc.sql(LOAD)
                .param(aggregateId)
                .query(JdbcOrderEventStore::toRecord)
                .list();
    }

    @Override
    public long lastSequence(String aggregateId) {
        return jdbc.sql(LAST_SEQUENCE)
                .param(aggregateId)
                .query(Long.class)
                .single();
    }

    @Override
    public List<OrderEventRecord> loadFrom(String aggregateId, long afterSequence) {
        return jdbc.sql(LOAD_FROM)
                .param(aggregateId)
                .param(afterSequence)
                .query(JdbcOrderEventStore::toRecord)
                .list();
    }

    @Override
    public List<String> aggregateIds(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("une borne de balayage vaut au moins 1 : " + limit);
        }
        return jdbc.sql(AGGREGATE_IDS)
                .param(limit)
                .query(String.class)
                .list();
    }

    private static OrderEventRecord toRecord(ResultSet rs, int rowNum) throws java.sql.SQLException {
        return new OrderEventRecord(
                rs.getString("aggregate_id"),
                rs.getLong("sequence"),
                rs.getString("event_type"),
                rs.getObject("event_id", UUID.class),
                rs.getTimestamp("occurred_at").toInstant(),
                rs.getString("payload"));
    }
}
