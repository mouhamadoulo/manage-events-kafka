-- Le remboursement, sur la LIGNE EXISTANTE et non dans une seconde table (P6-T6).
--
-- WHY une colonne et pas une ligne : une commande n'a qu'un paiement, et ce paiement a au plus un
-- remboursement. Une table separee autoriserait deux remboursements pour une autorisation, ce qui
-- est exactement ce qu'une compensation ne doit jamais permettre — et la seule chose qui
-- l'interdirait serait alors une contrainte d'unicite, c'est-a-dire cette colonne, deplacee.
--
-- WHY ne pas reecrire `status` en 'REFUNDED' : l'histoire de ce qui a ete engage doit rester
-- lisible. Une autorisation remboursee n'est pas « non autorisee » — le client a bien ete debite,
-- puis credite, et son releve porte les deux mouvements. Ecraser le statut effacerait le premier.

alter table payment add column refund_id   varchar(64);
alter table payment add column refunded_at timestamptz;

-- Les deux colonnes vont ensemble, et seule une AUTORISATION se rembourse : un refus n'a rien
-- engage (saga-commande.md §5.1). L'ecrire dans la base et pas seulement dans le code fait
-- echouer un bug la ou il se produit, pas trois etapes de saga plus loin.
alter table payment add constraint payment_refund_shape check (
    (refund_id is null and refunded_at is null)
    or (refund_id is not null and refunded_at is not null and status = 'AUTHORIZED')
);

-- WHY cet index PARTIEL et NON UNIQUE : partiel parce que les remboursements sont le cas
-- minoritaire et qu'on ne cherche jamais un paiement par une reference nulle ; non unique parce
-- qu'une SECONDE contrainte unique sur cette table ferait LEVER le `on conflict (order_id) do
-- nothing` de l'autorisation sous concurrence, au lieu d'ecrire 0 ligne (CLAUDE.md §5, et le
-- defaut constate sur `shipment` en P6-T4). L'unicite de refund_id est deja garantie par le fait
-- qu'il derive d'un UUID et qu'une ligne n'en recoit qu'un.
create index if not exists payment_refund_id_idx
    on payment (refund_id)
    where refund_id is not null;
