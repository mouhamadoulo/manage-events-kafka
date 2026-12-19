-- Les trois tables locales d'inventory-service.
--
-- Versions 100 et plus : les versions 1 a 99 sont reservees aux migrations PARTAGEES, qui vivent
-- dans le jar de common-kafka (V1__processed_event, V2__outbox). Consequence documentee dans
-- CLAUDE.md §5 : toute migration partagee nee apres une locale sera « out of order », d'ou
-- spring.flyway.out-of-order a true.

-- Le stock, par article.
--
-- WHY deux colonnes et non une : « disponible » est ce qu'on peut encore promettre, « reserve »
-- est ce qui est promis mais pas encore expedie. Les confondre rendrait impossible de distinguer
-- un stock epuise d'un stock entierement promis — et c'est pourtant la difference entre « on
-- rachete » et « on expedie ».
create table if not exists stock (
    sku         varchar(64) primary key,
    available   integer     not null,
    reserved    integer     not null default 0,
    updated_at  timestamptz not null default clock_timestamp(),

    -- Le filet de securite du verrou. Si un chemin de code oubliait le « for update », deux
    -- transactions concurrentes sur le dernier article passeraient la verification applicative
    -- toutes les deux ; c'est cette contrainte qui ferait alors echouer la seconde, au lieu de
    -- laisser un stock negatif que personne ne remarquerait avant l'inventaire.
    constraint stock_available_positive check (available >= 0),
    constraint stock_reserved_positive check (reserved >= 0)
);

-- Projection locale des lignes de commande, alimentee par OrderPlaced.
--
-- WHY cette table existe : inventory-service reserve sur PaymentAuthorized, qui ne porte PAS les
-- lignes de la commande — et il ne doit pas les porter, le paiement n'ayant pas a raconter le
-- detail d'un panier. Les autres sorties seraient pires : appeler order-service en synchrone
-- reintroduit le couplage que ce projet refuse, et partager sa base l'aggrave. Un service garde
-- donc localement ce dont il a besoin. La verite du panier reste chez order-service ; ceci n'en
-- est qu'une copie de travail.
--
-- WHY pas de prix : le stock n'a rien a faire d'un prix unitaire. Recopier tout le contrat
-- obligerait a migrer cette base a chaque evolution d'un champ que ce service ignore.
create table if not exists order_lines (
    order_id    varchar(64) not null,
    sku         varchar(64) not null,
    quantity    integer     not null,
    received_at timestamptz not null default clock_timestamp(),

    primary key (order_id, sku),
    constraint order_lines_quantity_positive check (quantity > 0)
);

-- La decision de reservation, une ligne par commande.
--
-- WHY en plus de processed_event : les deux repondent a des questions differentes. processed_event
-- dit « ai-je deja vu cet evenement, dans ce groupe » — fenetre de deduplication, purgee au bout
-- de 30 jours, contournee par un rejeu manuel depuis la DLT. Cette table dit « cette commande
-- a-t-elle deja consomme du stock », et c'est vrai pour toujours. Sur du stock, la difference
-- n'est pas theorique : une double reservation fait disparaitre de la marchandise sans qu'aucune
-- commande ne l'explique.
create table if not exists reservation (
    order_id    varchar(64) primary key,
    status      varchar(16) not null,
    -- L'article fautif, sur un refus seulement. C'est lui qui part dans StockUnavailable.
    sku         varchar(64),
    decided_at  timestamptz not null default clock_timestamp(),

    constraint reservation_status_known check (status in ('RESERVED', 'UNAVAILABLE')),
    constraint reservation_shape check (
        (status = 'RESERVED' and sku is null)
        or (status = 'UNAVAILABLE' and sku is not null)
    )
);

-- WHY cet index : P6-T5 et les tableaux de bord compteront les ruptures par article. Partiel,
-- parce que les reservations reussies sont le cas majoritaire et qu'on ne les cherche jamais
-- par sku — leur detail est dans order_lines.
create index if not exists reservation_unavailable_sku_idx
    on reservation (sku)
    where status = 'UNAVAILABLE';
