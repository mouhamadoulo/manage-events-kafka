package com.formation.eda.order.domain;

/**
 * Une ligne <b>demandee</b> par le client : un article et une quantite, sans prix.
 *
 * <p>WHY un type distinct d'{@link com.formation.eda.events.order.OrderLine} : ce sont deux
 * choses differentes, et les confondre est exactement le defaut que P12-T8 corrige. Ce que le
 * client exprime est une intention d'achat ; ce que l'evenement transporte est une ligne
 * <b>tarifee</b>, dont le prix a ete decide par le serveur. Tant qu'un seul type portait les
 * deux, le prix arrivait par le meme chemin que la quantite — c'est-a-dire du client.
 *
 * <p>La preuve que ce n'etait pas theorique est dans la base : avant cette tache,
 * {@code SKU-1} avait ete commande entre <b>9,00</b> et <b>600,00</b>, le meme article, par le
 * seul effet du corps de la requete.
 */
public record RequestedLine(String sku, int quantity) {
}
