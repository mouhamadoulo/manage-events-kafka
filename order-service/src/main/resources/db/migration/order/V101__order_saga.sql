-- Ce qu'il faut a l'agregat Order pour SUIVRE la saga, et non seulement la demarrer (P6-T5).
--
-- Version 101 : les versions 1 a 99 restent reservees aux migrations partagees de common-kafka.
-- Emplacement frere de db/migration/shared, jamais imbrique (CLAUDE.md §5).

-- Les lignes de la commande, telles qu'elles ont ete passees.
--
-- WHY order-service doit les garder alors qu'il ne les gardait pas : pour savoir qu'une commande
-- est entierement servie, il faut savoir combien d'articles elle attend. C'est l'information que
-- §6.2 de la carte de saga appelle « il connait le nombre de lignes attendu, il l'a dans
-- OrderPlaced » — sauf qu'il ne relit pas ses propres evenements avant la phase 8. Il l'ecrit donc
-- ici, dans la MEME transaction que la commande et sa ligne d'outbox.
--
-- WHY une cle primaire (order_id, line_no) et non (order_id, sku) : rien n'interdit a une commande
-- de porter deux lignes sur le meme article, et la cle par sku en perdrait une en silence
-- (« on conflict do nothing ») ou ecraserait sa quantite. order-service est PROPRIETAIRE de la
-- commande : il n'a pas le droit d'en stocker une version appauvrie. Le comptage, lui, se fait sur
-- les sku DISTINCTS — c'est une question posee a ces lignes, pas leur forme de stockage.
create table order_line (
    order_id    text           not null references orders (order_id),
    line_no     integer        not null,
    sku         text           not null,
    quantity    integer        not null,
    unit_price  numeric(19, 2) not null,

    primary key (order_id, line_no),

    constraint order_line_quantity_positive check (quantity > 0),
    constraint order_line_price_not_negative check (unit_price >= 0)
);

-- Les articles dont la reservation est CONFIRMEE, un par ligne.
--
-- WHY une table et non un compteur sur orders : une commande de 3 articles recoit 3 StockReserved,
-- sur jusqu'a 3 partitions, dans un ordre quelconque, et chacun peut etre relivre. Un compteur
-- incremente atteindrait 3 avec deux articles sur trois des qu'un evenement est rejoue — depuis la
-- DLT, apres un rebalancing, ou par la livraison « au moins une fois » de Kafka. La cle primaire
-- (order_id, sku) rend le comptage idempotent PAR CONSTRUCTION (§6.2).
--
-- C'est le MEME mecanisme que reserved_line dans shipping-service, et ce n'est pas une
-- duplication a factoriser : les deux services comptent pour des raisons differentes
-- (l'un decide d'expedier, l'autre fait avancer l'etat de la commande), dans deux bases qui
-- n'ont aucun moyen de se lire. Mettre ce comptage en commun creerait precisement le couplage
-- que la saga choregraphiee existe pour eviter.
create table order_reservation (
    order_id    text        not null references orders (order_id),
    sku         text        not null,
    quantity    integer     not null,
    reserved_at timestamptz not null default clock_timestamp(),

    primary key (order_id, sku),

    constraint order_reservation_quantity_positive check (quantity > 0)
);

-- Quand l'etat a change pour la derniere fois.
--
-- WHY cette colonne arrive maintenant : jusqu'ici le statut ne changeait jamais — toute commande
-- naissait et restait en PENDING_PAYMENT. C'est aussi ce que P6-T7 lira pour trouver les commandes
-- expirees, et created_at ne conviendrait pas : une commande qui vient de passer a PENDING_STOCK
-- n'est pas en retard parce qu'elle a ete passee il y a longtemps.
alter table orders add column status_changed_at timestamptz not null default clock_timestamp();

-- WHY un index partiel sur les etats NON terminaux : la question que P6-T7 posera est « quelles
-- commandes sont bloquees », jamais « quelles commandes sont terminees ». Les terminales
-- s'accumulent sans limite et n'ont rien a faire dans cet index — c'est le meme raisonnement que
-- outbox_pending_idx, dont P5-T6 a mesure qu'il rend le polling constant quand la table grossit.
create index orders_unfinished_idx on orders (status_changed_at)
    where status not in ('COMPLETED', 'CANCELLED');
