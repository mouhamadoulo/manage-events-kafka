-- P8-T7 : photographies de l'agregat, pour eviter de replier toute l'histoire a chaque lecture.
--
-- CETTE TABLE EST UN CACHE, ET RIEN D'AUTRE. C'est la seule chose a retenir d'ici. On peut la
-- vider a tout instant sans perdre un octet d'information : chaque ligne est entierement
-- recalculable depuis order_events. Tout ce qui suit decoule de ce statut.
--
-- Pas de cle etrangere vers order_events : un cache ne contraint pas sa source. Et aucune
-- contrainte unique en plus de la cle primaire — c'est le piege de la seconde contrainte
-- arbitree, paye en phase 6 (cf. CLAUDE.md §5) : « aggregate_id primary key » suffit, et une
-- unicite redondante ferait LEVER le « on conflict » sous concurrence.
create table if not exists order_snapshot (

    -- La commande photographiee. Une seule photo par commande : la derniere seule interesse, les
    -- precedentes ne servent a rien qu'un historique de cache. Le « on conflict do update » qui
    -- en decoule est donc sans condition, contrairement a celui de order_summary : il n'y a pas
    -- de lecteur a proteger d'un retour en arriere, seulement une photo a remplacer.
    aggregate_id      text        not null,

    -- La sequence du DERNIER evenement replie dans cette photo. C'est de la que le chargement
    -- reprend : il lit les evenements de sequence strictement superieure.
    version           bigint      not null,

    -- L'EMPREINTE DE LA FORME de l'agregat au moment de la photo, et c'est la colonne qui evite
    -- le defaut central du pattern.
    --
    -- Une photo fige la STRUCTURE de l'agregat, pas seulement ses valeurs. Ajouter un champ a
    -- Order rend donc toutes les photos anterieures silencieusement fausses : le champ arrive a
    -- null, et les evenements qui l'auraient renseigne sont precisement ceux que la photo fait
    -- sauter. Une photo perimee est ainsi PIRE que pas de photo du tout.
    --
    -- L'empreinte n'est pas un numero qu'un developpeur pense a incrementer — ce serait un
    -- invariant non verifie se presentant comme une verification (cf. CLAUDE.md §5). Elle est
    -- DERIVEE des composants du record par reflexion : ajouter un champ la change tout seul, et
    -- toutes les photos d'avant deviennent inutilisables sans que personne n'ait eu a y penser.
    format            text        not null,

    -- L'etat replie, serialise. jsonb et non json : la forme canonique evite qu'une difference
    -- d'espaces fasse croire a deux photos differentes.
    state             jsonb       not null,

    created_at        timestamptz not null default now(),

    constraint order_snapshot_pkey primary key (aggregate_id),
    constraint order_snapshot_version_positive check (version >= 1)
);

-- Pas d'index supplementaire : cette table ne se lit QUE par cle primaire, un agregat a la fois.
-- Un index sur created_at ne servirait qu'a une purge par anciennete, qui n'existe pas — on ne
-- purge pas un cache d'une ligne par commande, on l'ecrase.
