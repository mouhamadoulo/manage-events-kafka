-- P12-T8 : le prix vient du serveur, et d'aucun autre endroit.
--
-- Jusqu'ici le prix etait un champ du corps de POST /orders, borne par @DecimalMax et @Digits :
-- donc un prix de 0,01 EUR sur un article a 600 EUR passait la validation, la base, le schema
-- JSON et tout consumer en aval, sans qu'une seule verification n'ait quoi que ce soit a redire.
-- La trace en est dans order_line : SKU-1 y figure entre 9,00 et 600,00 pour le meme article.
--
-- WHY une table plutot qu'une constante dans le code : un prix change, et il change sans
-- redeploiement. Et WHY le prix reste copie dans order_line et dans l'evenement : c'est le prix
-- AU MOMENT de la commande. Le relire dans ce catalogue pour afficher une commande passee
-- reecrirait le passe a chaque changement de tarif.

create table product (
    sku        varchar(64)   primary key,
    unit_price numeric(9, 2) not null,
    currency   char(3)       not null,
    -- Retire de la vente, mais conserve : les commandes passees le referencent.
    active     boolean       not null default true,
    updated_at timestamptz   not null default clock_timestamp(),

    constraint product_price_positive check (unit_price > 0),
    -- Meme motif qu'a l'entree de l'API. Le depot a paye en P9-T4 un sku porteur d'un saut de
    -- ligne, qui fabriquait une ligne de journal entiere dans analytics-service.
    constraint product_sku_shape check (sku ~ '^[A-Za-z0-9._-]+$')
);

-- UNE seule contrainte unique sur cette table, la cle primaire, et c'est deliberé : une seconde
-- ferait LEVER un « on conflict (sku) do nothing » sous concurrence, au lieu de ne rien faire
-- (piege paye en P6-T4 sur la table shipment).

comment on table product is
    'Catalogue de vente. Source unique du prix : un prix fourni par un client est refuse.';

-- Amorcage : les dix articles reellement presents dans l''historique, au prix le plus frequent
-- qu''ils y portent. Sans cela, toute commande rejouant un SKU connu serait refusee en 400 et la
-- saga ne passerait plus du tout — le catalogue serait correct et le labo, mort.
insert into product (sku, unit_price, currency) values
    ('SKU-1',      10.00, 'EUR'),
    ('SKU-2',       5.00, 'EUR'),
    ('SKU-3',      10.00, 'EUR'),
    ('SKU-4',      80.00, 'EUR'),
    ('SKU-LIVE',   60.00, 'EUR'),
    ('SKU-P6T2',   19.90, 'EUR'),
    ('SKU-P6T3',   12.50, 'EUR'),
    ('SKU-RARE',    9.90, 'EUR'),
    ('SKU-SECURE', 19.90, 'EUR'),
    ('SKU-VIDE',    7.00, 'EUR')
on conflict (sku) do nothing;
