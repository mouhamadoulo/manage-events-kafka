-- Outbox transactionnel (P5-T2).
--
-- Migration PARTAGEE : elle vit dans le jar de common-kafka, comme V1__processed_event.sql.
-- Les 5 services de la saga (phase 6) ecriront dans cette meme table sans la recopier.
-- Versions 1 a 99 reservees au partage ; un service numerote ses migrations locales a partir
-- de 100, dans un emplacement FRERE (Flyway ecarte une sous-location, en silence).
--
-- Pourquoi cette table existe : Postgres et Kafka sont deux ressources transactionnelles
-- distinctes, et il n'y a pas de transaction commune. Ecrire l'etat puis publier perd
-- l'evenement si la publication echoue ; publier puis ecrire perd la commande, et les
-- consumers ont deja reagi. La seule sortie est de n'avoir qu'UNE ressource : l'evenement est
-- ecrit ici, dans la meme transaction que l'etat, et un processus separe le publie ensuite.
create table outbox (
    id                 bigserial   primary key,

    aggregate_id       text        not null,

    -- LA garantie d'ordre, et ce n'est PAS `id`.
    --
    -- `id` est un bigserial : il est attribue a l'INSERT, pas au COMMIT. Deux transactions
    -- concurrentes (T1 prend 1, T2 prend 2, T2 committe d'abord) et un polling qui tombe entre
    -- les deux commits ne voit que 2 : il le publie, puis publie 1 APRES. Inversion franche, et
    -- `FOR UPDATE SKIP LOCKED` n'y change rien — la ligne 1 n'est pas verrouillee, elle est
    -- INVISIBLE.
    --
    -- Cette colonne est donc attribuee dans la transaction metier, contigue par agregat, et le
    -- publisher ne publie que des sequences contigues : s'il voit la 2 sans la 1, il attend.
    aggregate_sequence bigint      not null,

    -- Retrouver la classe Java a la publication : le payload seul ne dit pas quoi construire.
    event_type         text        not null,

    -- Headers de contrat (cf. EventHeaders), que le payload ne porte pas en tant que headers.
    -- Stockes en colonnes explicites et non en blob serialise : un blob n'est ni interrogeable
    -- ni verifiable, et ces trois headers sont connus et stables.
    event_id           uuid        not null,
    correlation_id     text        not null,

    -- NE PAS la recalculer a la publication. DomainEvent.partitionKey() est une methode : si
    -- sa regle change, les lignes deja ecrites doivent partir sur la partition decidee a
    -- l'ecriture, pas sur une nouvelle — sinon l'ordre par agregat casse au deploiement.
    partition_key      text        not null,

    -- La destination est decidee par l'ECRIVAIN. Un publisher generique n'a pas a router.
    topic              text        not null,

    -- Le contrat, lisible par un humain. jsonb et non text : Postgres valide que c'est du
    -- JSON, et on peut interroger dedans pour diagnostiquer.
    -- PIEGE : un setString sur une colonne jsonb echoue (« column is of type jsonb but
    -- expression is of type character varying »). Tout INSERT porte ?::jsonb.
    payload            jsonb       not null,

    created_at         timestamptz not null default now(),

    -- Unique marqueur d'etat publie. Pas de colonne `status` a cote : deux representations du
    -- meme fait divergent toujours.
    published_at       timestamptz,

    -- Une ligne peut etre IMPOSSIBLE a publier, et les cas sont reels ici : payload refuse par
    -- json.fail.invalid.schema=true, event_type absent du registre (deploiement plus ancien),
    -- sujet non enregistre au Schema Registry. Sans ces colonnes, une seule ligne arrete toute
    -- l'outbox sans laisser de trace de la cause.
    attempts           int         not null default 0,
    last_error         text,
    quarantined_at     timestamptz,

    -- C'est elle qui arbitre entre deux transactions concurrentes sur le meme agregat : l'une
    -- passe, l'autre rejoue. C'est aussi, mot pour mot, la contrainte que P8-T1 imposera a
    -- l'event store — cette colonne n'est donc pas jetable, contrairement a l'entite JPA.
    constraint outbox_aggregate_sequence_unique unique (aggregate_id, aggregate_sequence)
);

-- Trois requetes dans cette phase, trois index. Chacun dit laquelle il sert.

-- 1. Le polling : les lignes a publier, par agregat et par sequence. Index PARTIEL, donc il ne
--    contient que la file d'attente — quelques lignes — et non l'historique entier. C'est ce
--    qui garde le polling constant quand la table grossit.
create index outbox_pending_idx
    on outbox (aggregate_id, aggregate_sequence)
    where published_at is null and quarantined_at is null;

-- 2. La metrique d'age : min(created_at) sur la file. L'index ci-dessus porte sur
--    (aggregate_id, aggregate_sequence) et ne sert PAS cette requete — chaque scrape
--    scannerait la file entiere.
create index outbox_pending_age_idx
    on outbox (created_at)
    where published_at is null and quarantined_at is null;

-- 3. La purge horaire : delete ... where published_at < seuil. Sans cet index, le delete
--    scanne toute la table chaque heure — exactement ce que l'index partiel evite au polling.
--    Celui-ci porte sur l'historique : c'est le prix de la purge, paye une fois par heure.
create index outbox_published_idx
    on outbox (published_at)
    where published_at is not null;

-- Borne de contiguite, et pourquoi elle est une table a part.
--
-- Le publisher doit savoir quelle sequence est la suivante attendue pour un agregat. La
-- reponse evidente — max(aggregate_sequence) where published_at is not null — ne tient pas :
-- la purge efface precisement ces lignes. Apres la premiere purge, le publisher attendrait une
-- sequence qu'il ne verrait plus jamais, et l'agregat se bloquerait EN SILENCE.
--
-- Une ligne par agregat, mise a jour dans la meme transaction que le marquage, et JAMAIS
-- purgee. C'est aussi, en phase 8, l'amorce du numero de version de l'agregat.
create table outbox_progress (
    aggregate_id            text   primary key,
    last_published_sequence bigint not null
);
