-- Etat du paiement, une ligne par commande.
--
-- WHY cette table EN PLUS de processed_event (ADR-004 §4) : les deux repondent a des questions
-- differentes, et les confondre autorise deux fois le meme paiement.
--   processed_event : « ai-je deja vu cet eventId, dans ce groupe ? » — fenetre de
--                     deduplication, purgee au bout de 30 jours, indexee par evenement.
--   payment         : « cette commande a-t-elle deja une decision ? » — etat metier, permanent,
--                     indexe par commande.
-- Un rejeu manuel depuis la DLT, ou une purge de la fenetre, fait reapparaitre un evenement deja
-- traite : seule cette table l'arrete.
--
-- WHY version 100 et non 3 : les versions 1 a 99 sont reservees aux migrations PARTAGEES, qui
-- vivent dans le jar de common-kafka (V1__processed_event, V2__outbox). La consequence de cette
-- reserve est documentee dans CLAUDE.md §5 : toute migration partagee nee apres une locale sera
-- « out of order », d'ou spring.flyway.out-of-order a true dans application.yml.

create table if not exists payment (
    -- La commande EST la cle. Pas d'identifiant technique : il n'apporterait rien et permettrait
    -- deux lignes pour la meme commande, ce qui est exactement ce que cette table interdit.
    order_id        varchar(64)  primary key,
    customer_id     varchar(64)  not null,
    status          varchar(16)  not null,
    amount          numeric(12, 2) not null,
    currency        char(3)      not null,
    -- Reference de l'autorisation chez le prestataire. C'est elle qu'un remboursement annulera
    -- (P6-T6) : sans elle, il n'y a rien a compenser. Nulle sur un refus, par construction.
    authorization_id varchar(64),
    decline_reason  varchar(32),
    decided_at      timestamptz  not null default clock_timestamp(),

    -- Invariants ecrits dans la base et non seulement dans le code : une autorisation porte une
    -- reference et aucun motif, un refus l'inverse. Les violer est un bug, et il doit echouer la
    -- ou il se produit, pas trois etapes de saga plus loin.
    constraint payment_status_known check (status in ('AUTHORIZED', 'DECLINED')),
    constraint payment_authorized_shape check (
        (status = 'AUTHORIZED' and authorization_id is not null and decline_reason is null)
        or (status = 'DECLINED' and authorization_id is null and decline_reason is not null)
    ),
    constraint payment_amount_positive check (amount > 0)
);

-- WHY cet index : P6-T9 et les tableaux de bord compteront les refus par motif, et la table
-- grossit d'une ligne par commande. Partiel, parce que les autorisations sont le cas majoritaire
-- et qu'on ne les cherche jamais par motif.
create index if not exists payment_declined_reason_idx
    on payment (decline_reason)
    where status = 'DECLINED';
