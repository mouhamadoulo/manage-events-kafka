-- Les trois tables locales de shipping-service.
--
-- Versions 100 et plus : les versions 1 a 99 sont reservees aux migrations PARTAGEES, qui vivent
-- dans le jar de common-kafka (V1__processed_event, V2__outbox). Consequence documentee dans
-- CLAUDE.md §5 : toute migration partagee nee apres une locale sera « out of order », d'ou
-- spring.flyway.out-of-order a true.

-- Projection locale des ARTICLES ATTENDUS, alimentee par OrderPlaced.
--
-- WHY seulement le sku, sans quantite ni prix : ce service ne repond qu'a une question, « tous les
-- articles sont-ils reserves ? ». La quantite ne l'aide pas a y repondre — inventory-service a
-- deja decide tout ou rien par commande (§6.3), donc un StockReserved sur un sku vaut « cette
-- ligne est servie ». Recopier davantage obligerait a migrer cette base a chaque evolution d'un
-- champ que ce service ignore.
create table if not exists expected_line (
    order_id    varchar(64) not null,
    sku         varchar(64) not null,
    known_at    timestamptz not null default clock_timestamp(),

    primary key (order_id, sku)
);

-- Les articles DEJA RESERVES d'une commande, un par ligne.
--
-- WHY une table et non un compteur dans expected_line : une commande de 3 articles recoit 3
-- StockReserved sur jusqu'a 3 partitions, dans un ordre quelconque, et chacun peut etre relivre.
-- Un compteur incremente atteindrait 3 avec deux articles sur trois des qu'un evenement est
-- rejoue — ce que la livraison « au moins une fois » de Kafka garantit. La cle primaire
-- (order_id, sku) rend le comptage idempotent PAR CONSTRUCTION : reinserer ne change rien, et
-- « combien » se lit toujours par un count sur des lignes distinctes (§6.2).
create table if not exists reserved_line (
    order_id    varchar(64) not null,
    sku         varchar(64) not null,
    quantity    integer     not null,
    reserved_at timestamptz not null default clock_timestamp(),

    primary key (order_id, sku),

    constraint reserved_line_quantity_positive check (quantity > 0)
);

-- Le registre des expeditions. Une commande, au plus un colis.
--
-- WHY cette table alors que processed_event existe deja : celui-la repond « ai-je deja vu cet
-- evenement, dans ce groupe », sa fenetre se purge au bout de 30 jours, et un rejeu manuel depuis
-- la DLT le contourne. Ici la question est autre et l'enjeu est physique : « cette commande a-t-elle
-- deja un colis ? ». Deux colis pour une commande ne se rattrapent pas par un redemarrage.
--
-- La cle primaire sur order_id est ce qui rend la creation atomique : « insert ... on conflict
-- do nothing » tranche entre deux passages concurrents du dernier StockReserved, sans verrou
-- applicatif.
--
-- WHY order_id est la SEULE contrainte unique de cette table, alors que shipment_id et
-- tracking_number sont uniques de fait : « on conflict (order_id) » ne designe qu'UN arbitre.
-- Une seconde contrainte unique n'est pas couverte par cette clause, donc une insertion qui la
-- viole LEVE au lieu de ne rien faire. Et c'est precisement ce qui arrive sous concurrence :
-- deux livraisons du dernier StockReserved passent toutes deux la pre-verification sur la cle
-- primaire (aucune des deux n'est encore commitee), les deux inserent, et la perdante bute sur
-- l'autre index unique — pas sur l'arbitre. Un « unique » sur shipment_id ne faisait que
-- redire ce que la cle primaire garantit deja (shipment_id est DERIVE de order_id, cf.
-- Shipment.shipmentIdFor) : redondant, et c'est la redondance qui cassait le do nothing.
-- Constate par JdbcShippingIT.twoConcurrentLastArticlesCreateOneShipment, qui echouait sur
-- « duplicate key value violates unique constraint "shipment_shipment_id_key" ».
--
-- Corollaire : le jour ou shipment_id cessera d'etre derive (un vrai transporteur le fournit),
-- son unicite redeviendra une vraie question — et il faudra alors la traiter comme un conflit a
-- gerer, pas comme un second arbitre qu'on ajoute en silence.
create table if not exists shipment (
    order_id        varchar(64) primary key,
    shipment_id     varchar(64) not null,
    carrier         varchar(64) not null,
    tracking_number varchar(64) not null,
    created_at      timestamptz not null default clock_timestamp(),

    -- Un numero de suivi vide serait communique au client tel quel. Le record le refuse deja ;
    -- la base le refuse aussi, parce qu'un INSERT peut venir d'ailleurs que du code applicatif.
    -- WHY un CHECK et non une contrainte unique : un check ne cree aucun index, et n'entre donc
    -- jamais en concurrence avec l'arbitre du « on conflict ».
    constraint shipment_tracking_not_blank check (length(trim(tracking_number)) > 0)
);

-- Retrouver une expedition par son identifiant ou par son numero de suivi, pour le support
-- client. Index NON uniques, pour la raison ci-dessus.
create index if not exists shipment_shipment_id_idx on shipment (shipment_id);
create index if not exists shipment_tracking_idx on shipment (tracking_number);
