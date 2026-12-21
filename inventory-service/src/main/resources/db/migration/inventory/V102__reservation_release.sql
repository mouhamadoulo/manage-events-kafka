-- La liberation du stock, et la memoire d'une annulation arrivee avant toute reservation
-- (P6-T7, docs/saga-commande.md §5.3 et §6.4).
--
-- Deux statuts s'ajoutent a la table existante plutot qu'une table de plus, et c'est la meme
-- raison que cote paiement : `reservation` repond deja a « cette commande a-t-elle une decision
-- de stock ? ». « Elle est liberee » et « elle est annulee avant decision » en sont deux.
-- Surtout, la memoire doit occuper la LIGNE de la commande : c'est ainsi que le
-- `on conflict (order_id) do nothing` de claim() refuse de lui-meme une reservation qui
-- arriverait apres — sans verification prealable, donc sans fenetre entre lire et ecrire. Avec
-- une table a part, deux threads (l'un sur OrderCancelled, l'autre sur un PaymentAuthorized
-- sorti de .retry-1) pourraient tous deux ne rien lire et tous deux ecrire : du stock reserve
-- pour une commande morte, que plus aucun evenement ne viendrait liberer.

alter table reservation drop constraint reservation_status_known;
alter table reservation add constraint reservation_status_known
    check (status in ('RESERVED', 'UNAVAILABLE', 'RELEASED', 'CANCELLED'));

-- RELEASED garde sku null, comme RESERVED dont il est la suite : la liberation porte sur TOUTES
-- les lignes de la commande, jamais sur un article en particulier. CANCELLED aussi : rien n'a
-- ete engage, donc aucun article a nommer.
alter table reservation drop constraint reservation_shape;
alter table reservation add constraint reservation_shape check (
    (status in ('RESERVED', 'RELEASED', 'CANCELLED') and sku is null)
    or (status = 'UNAVAILABLE' and sku is not null)
);
