-- Repare les agregats dont la sequence est retombee SOUS leur marque de progres.
--
-- Le defaut, trouve le 2026-12-31 : `aggregate_sequence` etait tiree de
-- max(outbox.aggregate_sequence) alors que `outbox_progress.last_published_sequence` vit dans
-- une AUTRE table. Les deux n'ont pas la meme duree de vie — les lignes publiees de `outbox`
-- sont effacees par la purge, par un nettoyage de laboratoire ou par le truncate d'un test,
-- la marque de progres non. Le compteur redemarrait donc sous la marque, et le publisher
-- attendait une ligne que personne ne pouvait plus ecrire : l'index unique
-- (aggregate_id, aggregate_sequence) interdit de reecrire celle qui manque.
--
-- La cause est corrigee dans JdbcOutboxRepository (greatest des deux sources). Cette migration
-- ne traite que les bases DEJA abimees, dont la base de developpement d'inventory-service :
-- 1 843 lignes en attente, attempts a 0, jamais tentees, et aucun log au-dessus de DEBUG.
--
-- Ce qu'elle fait : ramener la marque juste sous la plus petite sequence en attente, de sorte
-- que la suite redevienne contigue. Les lignes repartent alors dans l'ordre de leur sequence,
-- qui est l'ordre d'ecriture de l'agregat — la garantie que toute la phase 5 protege. Elle ne
-- RECULE la marque que pour les agregats reellement bloques : un agregat sain a sa plus petite
-- sequence en attente juste APRES la marque, donc le where l'exclut.
-- D'abord lever la quarantaine que le garde-fou pose sur ce meme defaut. WHY ici : sur un
-- service deja demarre, le publisher peut condamner une ligne AVANT que cette migration
-- n'arrive — c'est arrive le 2026-12-31 a 21:51:27, deux lignes mises de cote neuf
-- centiemes de seconde apres le demarrage du contexte. Une reparation qui ne defait pas le
-- symptome qu'elle soigne laisserait l'ordre des operations decider du resultat, et une
-- ligne en quarantaine met son agregat entier de cote : les 1 843 lignes resteraient figees.
-- Le filtre porte sur le texte que OutboxQuarantine.sequenceFellBehind ecrit, donc il ne
-- peut pas liberer une ligne condamnee pour une autre raison.
update outbox
   set quarantined_at = null, last_error = null
 where quarantined_at is not null
   and last_error like 'sequence % retombee sous la marque de progres de %';

update outbox_progress p
   set last_published_sequence = plancher.mini - 1
  from (
      select aggregate_id, min(aggregate_sequence) as mini
        from outbox
       where published_at is null
         and quarantined_at is null
       group by aggregate_id
  ) as plancher
 where plancher.aggregate_id = p.aggregate_id
   and plancher.mini <= p.last_published_sequence;
