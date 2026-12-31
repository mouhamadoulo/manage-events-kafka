-- Report d'une ligne dont la publication a echoue de facon TRANSITOIRE (P11-T7).
--
-- D'ou vient cette colonne. L'experience de panne de P11-T7 a coupe le broker 60 s : une commande
-- acceptee pendant la coupure a recu un 202, et son OrderPlaced est parti en quarantaine 22,7 s
-- plus tard — dix tentatives a 2,5 s sur un TimeoutException « Topic shop.order.events.v1 not
-- present in metadata ». La quarantaine arretant tout l'agregat, l'OrderCancelled ecrit ensuite
-- par le balayage d'expiration est reste bloque derriere : la commande etait annulee en base et
-- personne en aval n'en savait rien. Le budget de tentatives, face a une panne d'infrastructure,
-- ne mesure pas une malformation : il mesure une duree de panne.
--
-- La correction tient en deux moities. Un echec dont une cause est retriable au sens de Kafka
-- (RetriableException, donc TimeoutException et toute la famille des metadonnees) ne compte plus
-- vers la quarantaine. Et comme une ligne qui ne quarantaine plus serait reessayee a chaque
-- tour de polling tant que dure la panne — a 500 ms le tour, 7 200 tentatives par heure, chacune
-- tenant une transaction et une connexion du pool pendant son delai d'envoi —, elle est reportee
-- d'un delai croissant et borne. Mesure sur une coupure de 60 s : 6 tentatives au lieu de 24,
-- puis une par minute au-dela, le delai plafonnant.
--
-- Pourquoi la colonne est NULLABLE, et ce que vaut son absence. Une ligne neuve n'a pas encore
-- echoue : elle doit partir au prochain tour, sans attendre. NULL se lit donc « des que
-- possible », et c'est aussi l'etat d'une ligne dont l'echec etait definitif — celle-la doit
-- atteindre max-attempts vite, pour etre signalee vite. Le report est reserve au transitoire.
--
-- Ce que cette colonne ne change PAS : une ligne reportee reste comptee comme « en attente » par
-- pending_count et par l'age de la plus vieille ligne. Depuis que le transitoire ne quarantaine
-- plus, l'indicateur de sante outbox et l'alerte EdaOutboxStuck sont les seuls a pouvoir
-- signaler une ligne qui ne part pas : les sortir des compteurs rendrait la panne invisible,
-- c'est-a-dire reconstruirait le defaut par un autre chemin.
alter table outbox
    add column next_attempt_at timestamptz;

-- L'index partiel sert la requete des candidats, qui lit « next_attempt_at is null or
-- next_attempt_at <= clock_timestamp() ». Il ne porte que sur les lignes en attente : les lignes
-- publiees sont l'ecrasante majorite de la table et n'ont aucune raison d'y figurer.
create index outbox_next_attempt_idx
    on outbox (next_attempt_at)
    where published_at is null and quarantined_at is null;
