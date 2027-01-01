package com.formation.eda.kafka.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Remet en attente une ligne d'outbox mise en quarantaine.
 *
 * <p><b>Pourquoi ce service existe.</b> La quarantaine était <b>à sens unique</b> : aucun code
 * ne remettait {@code quarantined_at} à null, alors que la DLT, elle, a son rejeu
 * ({@code /admin/dlt/replay}) depuis la phase 6. Une ligne condamnée ne se récupérait donc que
 * par un {@code update} à la main sur la base. Or la phase 11 a montré que la condamnation
 * pouvait être <b>injuste</b> : avant P11-T7, un budget de tentatives épuisé par une panne de
 * broker de 23 s condamnait un événement parfaitement sain, et le 2026-12-31 deux
 * {@code OrderPlaced} du 30/12 dormaient encore ainsi — commandes annulées en base, et personne
 * en aval au courant.
 *
 * <p><b>Ce n'est pas une file d'attente.</b> Défaire une quarantaine republie un événement, donc
 * les refus sont le vrai contenu de cette classe. Le plus utile est le dernier : une ligne dont
 * la séquence est retombée sous la marque de progrès de son agrégat serait <b>re-condamnée au
 * tour suivant</b>, en 500 ms, par le garde-fou de {@code OutboxPublisher}. La reprendre
 * donnerait à l'opérateur une quarantaine qui « revient toute seule ». Ce contrôle se dérive du
 * fait — la marque de progrès —, jamais du texte de {@code last_error} : une reprise ne doit pas
 * dépendre d'une chaîne de caractères, qu'un reformulage de message suffirait à casser.
 */
public class OutboxRequeueService {

    private static final Logger log = LoggerFactory.getLogger(OutboxRequeueService.class);

    private final OutboxRepository repository;

    public OutboxRequeueService(OutboxRepository repository) {
        this.repository = repository;
    }

    /**
     * Le verdict d'une demande de reprise.
     *
     * <p>WHY un verdict et non un booleen : l'appelant HTTP doit distinguer « cette ligne
     * n'existe pas » de « son etat interdit la reprise ». Avec un seul booleen, le controleur
     * devait deviner, en testant si l'agregat est nul — un couplage a la FORME du refus, qu'un
     * champ ajoute demain casserait sans que rien ne le signale.
     */
    public enum Outcome {
        /** La ligne est de nouveau en attente. */
        REQUEUED,
        /** Aucune ligne ne porte cet identifiant. */
        NOT_FOUND,
        /** La ligne existe, et son etat interdit la reprise. */
        CONFLICT
    }

    /**
     * Le sort d'une demande de reprise.
     *
     * @param previousError la cause de la condamnation, que la colonne perd en étant effacée.
     */
    public record RequeueReport(
            Outcome outcome,
            String reason,
            long id,
            String aggregateId,
            long aggregateSequence,
            String eventType,
            int previousAttempts,
            String previousError) {

        /**
         * WHY sans prefixe {@code is} : sur un record, un accesseur derive prefixe devient une
         * propriete Jackson et ajoute un champ fantome a la reponse (CLAUDE.md §5). Celui-ci est
         * un confort de lecture pour le code appelant ; la reponse, elle, porte {@code outcome},
         * qui en dit plus.
         */
        public boolean requeued() {
            return outcome == Outcome.REQUEUED;
        }
    }

    /** Les lignes en quarantaine, les plus anciennement condamnées d'abord. */
    /**
     * Le plafond de {@link #quarantined(int)}.
     *
     * <p>WHY un plafond et pas seulement un plancher : {@code limit} vient d'un parametre de
     * requete, et la methode charge chaque ligne en memoire puis les serialise en JSON. Sans
     * borne haute, un seul appel a {@code ?limit=1000000} suffit a faire lire tout ce que la
     * table porte — et sur un service bloque, elle en porte des milliers (1 855 mesurees sur
     * inventory le 2026-12-31). Le chiffre n'a pas besoin d'etre grand : cette vue sert a
     * trier, et un operateur qui voit cent lignes condamnees a deja sa reponse.
     */
    public static final int MAX_ROWS_PER_CALL = 100;

    public List<OutboxRowState> quarantined(int limit) {
        if (limit < 1 || limit > MAX_ROWS_PER_CALL) {
            throw new IllegalArgumentException(
                    "limit doit etre entre 1 et " + MAX_ROWS_PER_CALL + ", recu : " + limit);
        }
        return repository.quarantinedRows(limit);
    }

    public RequeueReport requeue(long id) {
        Optional<OutboxRowState> trouvee = repository.rowState(id);
        if (trouvee.isEmpty()) {
            return refus(id, null, "ligne introuvable");
        }
        OutboxRowState ligne = trouvee.get();

        if (ligne.publishedAt() != null) {
            return refus(id, ligne, "ligne deja publiee le " + ligne.publishedAt());
        }
        if (ligne.quarantinedAt() == null) {
            return refus(id, ligne, "ligne pas en quarantaine : elle est deja en attente");
        }

        OptionalLong marque = repository.lastPublishedSequence(ligne.aggregateId());
        if (marque.isPresent() && ligne.aggregateSequence() <= marque.getAsLong()) {
            // WHY ce refus : cf. le javadoc de la classe — le publisher la condamnerait de
            // nouveau au tour suivant, et la reprise aurait l'air de ne pas fonctionner.
            return refus(id, ligne, ("sequence %d retombee sous la marque de progres de %s (%d) : "
                    + "la reprise serait annulee au tour suivant. Reparer la marque d'abord.")
                    .formatted(ligne.aggregateSequence(), ligne.aggregateId(), marque.getAsLong()));
        }

        if (!repository.requeue(id)) {
            // Entre la lecture et l'ecriture, le publisher a pu publier la ligne ou un autre
            // operateur la reprendre. L'update porte les memes conditions, donc il n'a rien fait.
            return refus(id, ligne, "etat change entre la lecture et la reprise : rien n'a ete fait");
        }

        // WARN et non INFO : republier des evenements metier est une action d'operateur, et la
        // trace de ce qui a ete defait doit se retrouver sans savoir qu'on la cherche. La cause
        // effacee de la colonne est reportee ici, sinon elle disparait de partout.
        log.warn("ligne {} remise en attente : agregat {} sequence {} ({}), {} tentatives, "
                        + "condamnee pour « {} »",
                id, ligne.aggregateId(), ligne.aggregateSequence(), ligne.eventType(),
                ligne.attempts(), ligne.lastError());

        return new RequeueReport(Outcome.REQUEUED, "remise en attente", id, ligne.aggregateId(),
                ligne.aggregateSequence(), ligne.eventType(), ligne.attempts(), ligne.lastError());
    }

    private static RequeueReport refus(long id, OutboxRowState ligne, String raison) {
        log.info("reprise refusee pour la ligne {} : {}", id, raison);
        return new RequeueReport(ligne == null ? Outcome.NOT_FOUND : Outcome.CONFLICT, raison, id,
                ligne == null ? null : ligne.aggregateId(),
                ligne == null ? 0L : ligne.aggregateSequence(),
                ligne == null ? null : ligne.eventType(),
                ligne == null ? 0 : ligne.attempts(),
                ligne == null ? null : ligne.lastError());
    }
}
