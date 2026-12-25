-- Event store de l'agregat Order (P8-T1).
--
-- Migration LOCALE a order-service : emplacement FRERE de db/migration/shared (Flyway ecarte
-- une sous-location d'une autre location, en silence), et version >= 100, les versions 1 a 99
-- etant reservees aux migrations partagees de common-kafka.
--
-- CE QUE CETTE TABLE CHANGE. `orders` (V100) stocke un ETAT : le statut courant, le montant
-- courant. Elle repond a « ou en est la commande » et a rien d'autre — comment elle y est
-- arrivee, et ce qui a ete decide en chemin, est perdu a chaque UPDATE. Ici on stocke
-- l'HISTOIRE : une suite d'evenements immuables, dont l'etat n'est qu'un repli (P8-T2).
-- `orders` n'est pas supprimee pour autant : la saga de la phase 6 s'appuie dessus, et la
-- remplacer est l'objet de P8-T4 (projection) et P8-T5 (lecture).
create table order_events (

    -- Quelle commande. Pas une cle etrangere vers `orders` : l'event store est la SOURCE, et
    -- une contrainte vers une table de projection inverserait la dependance. Et une cle
    -- etrangere neuve casse les `truncate` des tests existants (CLAUDE.md §5).
    aggregate_id text        not null,

    -- Le rang de l'evenement DANS l'histoire de cette commande. Local a l'agregat, contigu,
    -- a partir de 1.
    --
    -- WHY pas un compteur global (un bigserial partage) : il serait un point de contention
    -- entre toutes les commandes, et il ne voudrait rien dire. Un bigserial est attribue a
    -- l'INSERT, pas au COMMIT — deux transactions concurrentes (T1 prend 1, T2 prend 2, T2
    -- committe d'abord) et un lecteur qui tombe entre les deux commits voit 2 sans 1. C'est
    -- exactement le raisonnement deja ecrit dans V2__outbox.sql, et il conclut pareil : la
    -- seule sequence qui ordonne vraiment est celle attribuee dans la transaction metier, par
    -- agregat.
    sequence     bigint      not null,

    -- Retrouver quoi construire a la relecture : le payload seul ne le dit pas.
    event_type   text        not null,

    -- L'identite de l'evenement, telle qu'elle part aussi dans Kafka (cf. EventHeaders). Elle
    -- permet de rapprocher une ligne d'ici d'un record du topic pendant un diagnostic.
    -- Volontairement SANS contrainte d'unicite : voir le bloc sur l'arbitre, plus bas.
    event_id     uuid        not null,

    -- QUAND LE FAIT A EU LIEU, pas quand on l'a range. Les deux different des qu'un rejeu ou un
    -- retard s'en mele, et confondre les deux fait raconter a l'histoire une chronologie qui
    -- n'est pas la sienne.
    occurred_at  timestamptz not null,
    recorded_at  timestamptz not null default now(),

    -- Le contrat, lisible par un humain. jsonb et non text : Postgres valide que c'est du JSON,
    -- et on peut interroger dedans pour diagnostiquer.
    -- PIEGE (deja paye sur l'outbox) : un setString sur une colonne jsonb echoue avec « column
    -- is of type jsonb but expression is of type character varying ». Tout INSERT porte ?::jsonb.
    payload      jsonb       not null,

    -- L'ARBITRE, et le seul.
    --
    -- C'est cette cle primaire qui rend l'ecriture idempotente (`on conflict (aggregate_id,
    -- sequence) do nothing`) et qui portera le controle de concurrence optimiste de P8-T3 :
    -- deux ecrivains qui calculent la meme sequence suivante ne peuvent pas gagner tous les deux.
    --
    -- NE PAS AJOUTER une seconde contrainte unique sur cette table — par exemple `unique
    -- (event_id)` « pour etre sur ». `on conflict (x) do nothing` ne designe qu'UN arbitre, et
    -- une seconde contrainte unique fait LEVER l'instruction au lieu de ne rien faire. Le defaut
    -- n'apparait que sous CONCURRENCE : en sequentiel la pre-verification trouve la ligne et ne
    -- fait rien, donc tous les tests restent verts. Paye sur la table `shipment` en phase 6
    -- (CLAUDE.md §5), ou la contrainte en trop ne faisait que redire ce que la cle primaire
    -- garantissait deja. `OrderEventStoreIT` verifie qu'il n'y a qu'un index UNIQUE ici.
    primary key (aggregate_id, sequence)
);

-- Rejouer TOUTE l'histoire, pour reconstruire une projection (P8-T6). La cle primaire sert deja
-- la lecture d'un agregat ; celui-ci sert le balayage complet dans un ordre stable.
-- Index NON unique, deliberement : voir le bloc sur l'arbitre ci-dessus.
create index order_events_replay_idx on order_events (recorded_at, aggregate_id, sequence);
