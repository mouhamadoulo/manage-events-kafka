package com.formation.eda.order.domain;

/**
 * Un <b>autre</b> evenement occupe deja la sequence visee (P8-T3).
 *
 * <p>Autrement dit : l'etat sur lequel l'appelant a decide n'est plus le dernier. Ce n'est pas une
 * corruption — l'histoire reste parfaitement lisible — et ce n'est pas une panne de la base. C'est
 * le resultat <b>attendu</b> d'une course, et la bonne suite est de relire l'agregat et de
 * redecider : la decision prise sur l'etat perime peut tres bien ne plus avoir lieu d'etre.
 *
 * <p><b>WHY une exception et non une valeur de retour</b>, alors qu'un doublon en est une : un
 * doublon laisse l'appelant continuer, un conflit l'interrompt. Rendre les deux comme deux valeurs
 * d'un meme enum rendrait trop facile de traiter le conflit comme un cas « deja fait » — et une
 * decision perdue en silence est exactement ce que ce controle existe pour empecher.
 *
 * <p>A la difference de {@link CorruptedHistoryException}, celle-ci est <b>transitoire</b> : la
 * meme operation, relancee sur l'etat a jour, a toutes les chances de passer.
 */
public class OptimisticConcurrencyException extends RuntimeException {

    private final String aggregateId;
    private final long sequence;

    public OptimisticConcurrencyException(String aggregateId, long sequence) {
        super("histoire de %s : la sequence %d est deja prise par un autre evenement — l'etat lu n'est plus le dernier"
                .formatted(aggregateId, sequence));
        this.aggregateId = aggregateId;
        this.sequence = sequence;
    }

    /** L'agregat a relire pour redecider. */
    public String aggregateId() {
        return aggregateId;
    }

    /** La sequence disputee. La version a jour vaut donc <b>au moins</b> celle-ci. */
    public long sequence() {
        return sequence;
    }
}
