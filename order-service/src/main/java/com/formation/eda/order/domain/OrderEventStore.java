package com.formation.eda.order.domain;

import java.util.List;

/**
 * L'histoire des commandes : une suite d'evenements immuables, par agregat.
 *
 * <p><b>Ce que ce port n'offre pas, et volontairement.</b> Aucune methode ne modifie ni ne supprime
 * un evenement. Un event store ne se corrige pas, il s'allonge : une decision erronee se repare
 * par un evenement de compensation, jamais par un {@code UPDATE}. C'est la propriete qui distingue
 * cette table de {@code orders}, et la retirer suffirait a reperdre tout ce que la phase 8 apporte.
 *
 * <p>Le repli de cette histoire en un agregat est l'objet de P8-T2 ; le controle de concurrence
 * optimiste par sequence attendue, celui de P8-T3. Ce port se contente d'ecrire et de relire.
 */
public interface OrderEventStore {

    /**
     * Ajoute un evenement a l'histoire de son agregat.
     *
     * <p><b>WHY un booleen et non une exception</b> quand la sequence est deja prise : au rejeu —
     * et un rejeu est le cas <b>normal</b> dans ce depot, chaque consumer pouvant relire un
     * evenement deja traite — reecrire un evenement deja stocke n'est pas une panne. L'appelant
     * doit pouvoir le constater sans lire un message d'erreur, et sans que sa transaction soit
     * annulee.
     *
     * <p>L'arbitre est la cle primaire {@code (aggregate_id, sequence)}, et c'est le seul index
     * unique de la table. Une seconde contrainte unique ferait <b>lever</b> l'instruction sous
     * concurrence au lieu de rendre {@code false} (CLAUDE.md §5) : l'invariant est verifie par
     * {@code OrderEventStoreIT}, pas seulement commente ici.
     *
     * @return {@code true} si l'evenement a ete ecrit, {@code false} si cette sequence etait deja
     *         prise pour cet agregat — quelqu'un d'autre a gagne, ou c'est un rejeu
     */
    boolean append(OrderEventRecord event);

    /**
     * Ajoute un evenement a la sequence <b>attendue</b>, en distinguant les deux raisons pour
     * lesquelles cela peut ne pas marcher (P8-T3).
     *
     * <p>La sequence attendue est portee par le record : un appelant qui a lu l'agregat en version
     * {@code v} ecrit en {@code v + 1}. Elle n'est pas passee une seconde fois en parametre — deux
     * facons de dire la meme chose finissent toujours par se contredire.
     *
     * <p><b>Ce que cette methode ajoute a {@link #append}, ce n'est pas une protection : c'est une
     * reponse exploitable.</b> La cle primaire protege deja la sequence. Mais {@code append} rend
     * {@code false} aussi bien quand l'evenement etait deja la (rejeu : rien a faire) que quand un
     * <b>autre</b> evenement a gagne la place (l'etat lu est perime : il faut redecider), et ces
     * deux suites n'ont rien de commun. Les confondre coute dans les deux sens — traiter un rejeu
     * en conflit envoie en DLT un evenement sain, traiter un conflit en rejeu perd une decision
     * sans un mot.
     *
     * @return {@link AppendOutcome#APPENDED} ou {@link AppendOutcome#DUPLICATE}
     * @throws OptimisticConcurrencyException si un <b>autre</b> evenement occupe cette sequence
     * @throws IllegalArgumentException si la sequence laisserait un <b>trou</b> dans l'histoire.
     *         C'est un defaut de l'appelant, pas une course : l'ecriture reussirait, et c'est la
     *         prochaine <b>lecture</b> qui echouerait — loin d'ici, et en accusant le repli
     */
    AppendOutcome appendOrConflict(OrderEventRecord event);

    /**
     * Cet evenement est-il deja dans l'histoire de cet agregat, a n'importe quelle sequence ?
     *
     * <p>WHY cette question existe, alors que {@code appendOrConflict} detecte deja un doublon :
     * elle le detecte <b>a sequence egale</b>, parce que c'est la cle primaire qui tranche. Or un
     * appelant qui calcule la sequence par « derniere + 1 » ne repropose jamais la meme sequence
     * pour un rejeu — l'histoire ayant grandi entre-temps, il en vise une libre. L'append
     * reussirait donc, et ajouterait une <b>seconde copie</b> du meme evenement plus loin dans
     * l'histoire. Rien n'echouerait a l'ecriture ; c'est le repli qui refuserait ensuite, pour
     * toujours, sur « un second OrderPlaced ». La deduplication a l'ecriture a donc besoin de
     * porter sur l'identite de l'evenement, pas sur la place qu'on lui propose.
     */
    boolean contains(String aggregateId, java.util.UUID eventId);

    /**
     * Toute l'histoire d'un agregat, <b>triee par sequence croissante</b>.
     *
     * @return vide si l'agregat n'a pas d'histoire. Ce n'est pas une erreur : c'est la reponse a
     *         « cette commande n'existe pas (encore) »
     */
    List<OrderEventRecord> load(String aggregateId);

    /**
     * Le rang du dernier evenement de cet agregat.
     *
     * @return {@code 0} si l'agregat n'a aucune histoire — et non un {@code Optional} vide : la
     *         prochaine sequence a ecrire vaut {@code lastSequence + 1} dans les deux cas, donc un
     *         agregat neuf cesse d'etre un cas particulier pour l'appelant
     */
    long lastSequence(String aggregateId);

    /**
     * Les evenements d'un agregat <b>strictement posterieurs</b> a une sequence (P8-T7).
     *
     * <p>WHY une requete a part plutot que filtrer le resultat de {@link #load} : filtrer en
     * memoire chargerait d'abord toute l'histoire, donc paierait exactement le cout que la
     * photographie existe pour eviter. Le gain d'un snapshot est dans le {@code where}, pas dans le
     * repli — replier dix evenements ou mille coute peu a cote de les lire.
     *
     * @return les evenements de sequence &gt; {@code afterSequence}, tries par sequence croissante
     */
    List<OrderEventRecord> loadFrom(String aggregateId, long afterSequence);

    /**
     * Les identifiants des agregats ayant une histoire, pour un balayage complet (P8-T6).
     *
     * <p><b>WHY une borne obligatoire en parametre</b> plutot qu'une methode qui rend tout : un
     * event store ne se vide jamais, donc cette liste ne fait que grandir, pour toujours. Une
     * signature sans borne invite a tout charger en memoire, et le defaut n'apparaitrait qu'une
     * fois l'histoire assez longue — c'est-a-dire en production, et jamais en test.
     *
     * <p><b>Corollaire que l'appelant doit traiter</b> : si la liste rendue atteint exactement la
     * borne, il y a peut-etre davantage d'agregats. Demander {@code limit + 1} est la facon de le
     * savoir, et la seule reponse sure est alors de ne <b>rien purger</b> — une reconstruction
     * bornee qui purge sans pouvoir tout restaurer transforme son garde-fou en mecanisme de perte
     * de donnees.
     *
     * @param limit nombre maximal d'identifiants rendus, strictement positif
     */
    List<String> aggregateIds(int limit);
}
