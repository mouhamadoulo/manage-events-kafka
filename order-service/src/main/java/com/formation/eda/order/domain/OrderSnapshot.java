package com.formation.eda.order.domain;

/**
 * Une photographie de l'agregat a une version donnee (P8-T7).
 *
 * @param state   l'etat replie. Son {@code version} fait foi pour reprendre le repli : c'est la
 *                sequence du dernier evenement qu'il contient
 * @param format  l'empreinte de la <b>forme</b> d'{@link Order} au moment de la photo, telle que
 *                {@link AggregateFingerprint} la derive. Une photo dont l'empreinte ne correspond
 *                plus est <b>inutilisable</b>, et c'est la seule facon de ne pas servir un etat
 *                silencieusement amput&eacute;
 */
public record OrderSnapshot(Order state, String format) {

    /** L'empreinte de la forme actuelle d'{@link Order}. Derivee, jamais saisie. */
    public static String currentFormat() {
        return AggregateFingerprint.of(Order.class);
    }

    /** Photographie l'etat courant, avec l'empreinte du moment. */
    public static OrderSnapshot of(Order state) {
        return new OrderSnapshot(state, currentFormat());
    }

    /**
     * @return vrai si cette photo a ete prise sur la forme actuelle de l'agregat
     */
    public boolean isUsable() {
        return currentFormat().equals(format);
    }
}
