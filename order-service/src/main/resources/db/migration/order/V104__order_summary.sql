-- Projection de lecture de l'agregat Order (P8-T4).
--
-- Migration LOCALE a order-service : emplacement FRERE de db/migration/shared, version >= 100.
--
-- CE QUE CETTE TABLE EST, ET CE QU'ELLE N'EST PAS. Elle ne contient aucune information : tout ce
-- qu'elle porte est DERIVE de `order_events`, et peut etre jete puis reconstruit (P8-T6). C'est la
-- difference avec `orders` (V100), qui est l'etat de la saga et que personne ne sait reconstruire.
-- Perdre cette table coute un rejeu ; perdre `order_events` coute l'histoire.
--
-- Corollaire direct, et il est facile a enfreindre : une projection ne doit JAMAIS refuser ce que
-- la source de verite a accepte. D'ou le peu de contraintes ici — pas de `check` qui redirait les
-- invariants de l'agregat (« COMPLETED implique un shipment_id », par exemple). Si l'agregat les
-- garantit, les repeter ici n'ajoute rien ; s'il cesse de les garantir, la projection se mettrait
-- a echouer sur une histoire parfaitement valide, et le cote lecture deviendrait une seconde
-- autorite, divergente. C'est l'exact inverse du raisonnement de la phase 6 sur `payment` — la, il
-- fallait re-exprimer les invariants dans la contrainte parce que la table PORTAIT la decision.
create table order_summary (

    -- La commande, et l'ARBITRE unique de cette table.
    --
    -- Un seul index unique ici, comme sur order_events, et pour la meme raison : `on conflict
    -- (order_id) do update` ne designe qu'un arbitre, et une seconde contrainte unique ferait
    -- LEVER l'instruction sous concurrence au lieu de la resoudre (CLAUDE.md §5, paye sur
    -- `shipment`). OrderSummaryIT compte les index UNIQUE de la table.
    order_id            text        not null primary key,

    customer_id         text        not null,

    -- Le statut, en texte et non en enum Postgres : un type enum se modifie par une migration,
    -- alors que la liste des etats vit dans le domaine (OrderStatus). Et c'est une projection :
    -- elle suit le domaine, elle ne le contraint pas.
    status              text        not null,

    -- numeric(19,2) et non `numeric` nu, et surtout pas un flottant. L'ECHELLE FAIT PARTIE DE
    -- L'INFORMATION pour de la monnaie : ce depot a deja vu un montant de 120,00 EUR partir sur le
    -- fil en 1.2E+2 par une conversion qui appelait stripTrailingZeros, message valide au regard du
    -- schema et illisible pour un humain (CLAUDE.md §5). Une colonne a echelle fixe rend la perte
    -- impossible ici, et OrderSummaryIT l'assert par isEqualTo, pas par comparaison numerique.
    total_amount        numeric(19,2) not null,
    currency            text        not null,

    -- Le nombre de lignes, pas les lignes. Une projection porte ce que la lecture demande ; le
    -- detail des lignes se lit dans l'histoire, qui l'a deja.
    line_count          integer     not null,

    -- Nuls tant que la commande n'est ni livree ni annulee. Pas de `check` qui lierait l'un au
    -- statut : voir l'en-tete.
    shipment_id         text,
    cancellation_reason text,

    -- LA COLONNE QUI REND LE PROJECTEUR IDEMPOTENT, et c'est tout le mecanisme de cette tache.
    --
    -- Elle porte la version de l'agregat que cette ligne REFLETE, c'est-a-dire la sequence du
    -- dernier evenement replie. L'ecriture est un `on conflict (order_id) do update ... where
    -- order_summary.version < excluded.version` : appliquer deux fois le meme evenement ne change
    -- rien, et appliquer un evenement PLUS ANCIEN que ce que la ligne reflete deja ne la fait pas
    -- revenir en arriere. La projection devient donc insensible a l'ordre et au nombre de
    -- livraisons, SANS table de deduplication — l'idempotence vient d'une garde monotone, pas d'une
    -- memoire de ce qui a ete traite.
    version             bigint      not null,

    -- Quand la projection a ete mise a jour, pour mesurer le LAG de lecture (P8-T9). A ne pas
    -- confondre avec occurred_at de l'evenement : l'ecart entre les deux EST le lag.
    updated_at          timestamptz not null default now(),

    -- La seule contrainte de forme : une version vient d'une sequence, qui part de 1.
    constraint order_summary_version_positive check (version >= 1)
);

-- PAS DE CURSEUR GLOBAL DANS CETTE TABLE, ET C'EST UNE DECISION.
--
-- Le reflexe est de retenir « jusqu'ou la projection a lu » dans order_events, par un
-- `recorded_at` ou un identifiant global. Les deux sont faux ici, et pour la raison deja ecrite
-- dans V103 a propos du bigserial : `recorded_at` vaut `now()`, soit l'heure de DEBUT DE
-- TRANSACTION, pas celle de l'insert ni celle du commit. Une transaction longue ecrit donc une
-- ligne dont l'horodatage est ANTERIEUR a des lignes deja commitees. Un projecteur qui retient
-- « derniere recorded_at vue » saute cette ligne pour toujours : trou silencieux dans le modele de
-- lecture, qu'aucune erreur ne signale.
--
-- Ce read-model etant par commande, il n'a besoin d'aucun ordre GLOBAL : l'ordre qui compte est
-- celui des sequences d'un agregat, et la cle primaire de order_events le garantit deja. La
-- reconstruction (P8-T6) balaye les agregats, pas une position. Une projection qui agrege
-- PLUSIEURS agregats (des totaux, des comptages) poserait la question autrement, et il faudrait
-- alors soit une sequence sans trou, soit une borne reculee d'une marge de securite.
