-- La correlation de l'affaire, gardee par l'agregat (P6-T7).
--
-- WHY cette colonne : une commande qui EXPIRE doit publier un OrderCancelled, et une expiration
-- n'a aucune enveloppe d'ou partir — « il ne s'est rien passe pendant N minutes » n'est pas un
-- fait que quelqu'un a publie. Sans cette colonne, l'annulation naitrait avec une correlation
-- NEUVE, et la trace serait coupee exactement la ou elle sert le plus : sur la saga qui est
-- morte. Le causationId, lui, reste nul — c'est la verite, rien n'a cause cet evenement.
--
-- WHY la garder ICI plutot que de relire l'outbox : la ligne d'outbox de l'OrderPlaced est
-- purgee au bout de quelques jours (P5-T5), et une commande peut expirer apres. L'etat de
-- l'agregat ne doit pas dependre d'une table de transport.

alter table orders add column correlation_id varchar(64);

-- Les commandes anterieures a cette migration n'en ont pas. Leur donner leur propre order_id
-- est le moins mauvais choix : c'est stable, non nul, et cela ne pretend pas les relier a une
-- chaine qu'on ne peut plus reconstituer. Une correlation inventee ex nihilo (un UUID neuf)
-- serait indistinguable d'une vraie.
update orders set correlation_id = order_id where correlation_id is null;

alter table orders alter column correlation_id set not null;
