package com.formation.eda.analytics.domain;

import java.time.Instant;

/**
 * Une ligne de commande re-clee par SKU, telle qu'elle voyage sur le topic de repartition de
 * P9-T4.
 *
 * <p><b>Pourquoi un type a part plutot que l'{@code OrderLine} du contrat.</b> Trois raisons.
 * D'abord {@code OrderLine} ne porte pas l'{@code orderId} : une fois la commande eclatee en
 * lignes, chaque ligne doit pouvoir dire de quelle commande elle vient, sinon le resultat du
 * join n'est rattachable a rien. Ensuite elle porte l'{@code unitPrice}, dont la confrontation
 * au stock n'a aucun usage — et un montant qui traverse un topic ramene la question de l'echelle
 * des {@code BigDecimal} (CLAUDE.md §5) pour rien. Enfin, publier un record du contrat sur un
 * topic interne lui fabriquerait un sujet parasite au Schema Registry, {@code
 * TopicRecordNameStrategy} faisant entrer le nom du topic dans celui du sujet.
 *
 * @param orderId    la commande d'origine, sans quoi le resultat du join n'est rattachable a rien
 * @param sku        l'article demande ; c'est la cle de partition apres re-clage
 * @param quantity   la quantite demandee, strictement positive
 * @param occurredAt l'horodatage de la commande, conserve pour mesurer l'age de la preuve
 */
public record OrderLineDemand(String orderId, String sku, int quantity, Instant occurredAt) {

    public OrderLineDemand {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("une ligne de commande sans orderId n'est "
                    + "rattachable a rien");
        }
        if (sku == null || sku.isBlank()) {
            // WHY: le SKU devient la cle de partition. Une cle vide partirait toute sur la meme
            // partition et se joindrait a la position d'un article qui n'existe pas.
            throw new IllegalArgumentException("une ligne de commande sans SKU ne peut pas etre "
                    + "re-clee : le SKU est la cle du join");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException(
                    "quantite demandee non strictement positive : " + quantity);
        }
    }
}
