-- Etat de l'agregat Order (P5-T3).
--
-- Migration LOCALE a order-service. Deux regles, toutes deux apprises a la dure :
--   - emplacement FRERE de db/migration/shared, jamais imbrique : Flyway ecarte une
--     sous-location d'une autre location, en silence (constate en P4-T6) ;
--   - version >= 100 : les versions 1 a 99 sont reservees aux migrations partagees de
--     common-kafka, et deux migrations de meme version font refuser le demarrage.
--
-- Cette table est VOLONTAIREMENT maigre, et elle est JETABLE : la phase 8 (P8-T1, P8-T2)
-- remplace cet etat par l'histoire de l'agregat — une suite d'evenements rejouee. Elle
-- n'existe ici que pour qu'il y ait quelque chose a committer dans la meme transaction que
-- l'outbox : sans etat en base, il n'y a pas de dual-write a resoudre, donc rien a apprendre.
create table orders (
    order_id     text        primary key,
    customer_id  text        not null,
    status       text        not null,
    total_amount numeric(19, 2) not null,
    currency     char(3)     not null,
    created_at   timestamptz not null default now()
);

-- Lire les commandes d'un client est la seule requete non triviale que cette table servira
-- avant d'etre remplacee. La projection read-model de la phase 8 (P8-T4) prendra la suite.
create index orders_customer_idx on orders (customer_id);
