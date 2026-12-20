-- La memoire d'une annulation arrivee AVANT toute decision (P6-T7, docs/saga-commande.md §6.4).
--
-- Le cas : une commande expire pendant que son OrderPlaced est bloque dans un etage de retry.
-- L'OrderCancelled, lui, part du topic principal et double l'OrderPlaced. Ce service recoit donc
-- l'annulation en premier, puis la demande d'autorisation d'une commande deja morte. Les trois
-- reponses possibles sont pesees en §6.4 : ignorer l'annulation est faux (on autoriserait
-- ensuite), rouvrir la commande est faux (annuler est definitif), se SOUVENIR est juste.
--
-- WHY la memoire vit dans payment et non dans une table a part : sans cela, la verification
-- serait une lecture suivie d'une ecriture, et deux threads — l'un traitant OrderCancelled,
-- l'autre OrderPlaced depuis .retry-1 — pourraient tous deux ne rien lire, puis ecrire chacun
-- leur ligne. Resultat : une autorisation ET une annulation, l'argent debite sans personne pour
-- le rendre. Ici c'est la CLE PRIMAIRE qui arbitre : il ne peut pas y avoir deux gagnants, et le
-- `on conflict (order_id) do nothing` de claim() refuse l'autorisation sans une ligne de code de
-- plus. La table repond deja a « cette commande a-t-elle une decision ? » ; « elle est annulee »
-- en est une.

-- Une annulation sans decision ne porte ni montant ni devise : ce service ne les connait pas —
-- OrderCancelled n'en transporte pas, justement parce que c'est payment-service qui les possede.
-- Les invariants des deux autres statuts, eux, ne bougent pas : ils sont re-exprimes ci-dessous.
alter table payment alter column amount drop not null;
alter table payment alter column currency drop not null;

alter table payment drop constraint payment_status_known;
alter table payment add constraint payment_status_known
    check (status in ('AUTHORIZED', 'DECLINED', 'CANCELLED'));

alter table payment drop constraint payment_authorized_shape;
alter table payment add constraint payment_authorized_shape check (
    (status = 'AUTHORIZED' and authorization_id is not null and decline_reason is null
        and amount is not null and currency is not null)
    or (status = 'DECLINED' and authorization_id is null and decline_reason is not null
        and amount is not null and currency is not null)
    -- La memoire : aucune ressource engagee, donc aucun des champs qui en temoignent.
    or (status = 'CANCELLED' and authorization_id is null and decline_reason is null
        and amount is null and currency is null)
);

-- Rendu explicite : un amount nul satisfait deja « amount > 0 » en SQL (NULL n'est pas faux),
-- mais le lecteur de cette table ne doit pas avoir a le savoir pour comprendre l'invariant.
alter table payment drop constraint payment_amount_positive;
alter table payment add constraint payment_amount_positive
    check (amount is null or amount > 0);
