-- Stock de demonstration.
--
-- WHY des donnees dans une migration : ce depot est un laboratoire, et le chemin nominal de la
-- saga doit pouvoir etre parcouru sur une base vierge, sans etape manuelle. Un article absent du
-- stock est traite comme une rupture (disponible = 0), ce qui est le comportement juste — mais
-- sans aucun article en stock, TOUTES les commandes seraient annulees et le chemin nominal serait
-- invisible.
--
-- Dans un vrai systeme, le stock arrive d'un referentiel ou d'un flux d'approvisionnement, jamais
-- d'une migration.
--
-- Les trois derniers articles existent pour promener la saga sur ses chemins a la demande :
--   SKU-RARE  : une seule piece, donc la deuxieme commande qui en demande echoue ;
--   SKU-VIDE  : zero piece, rupture immediate et reproductible ;
--   SKU-LIMIT : de quoi servir exactement une commande de 2, pour tester la borne.
insert into stock (sku, available) values
    ('SKU-1', 100),
    ('SKU-2', 100),
    ('SKU-3', 100),
    ('SKU-P6T2', 100),
    ('SKU-P6T3', 100),
    ('SKU-RARE', 1),
    ('SKU-VIDE', 0),
    ('SKU-LIMIT', 2)
on conflict (sku) do nothing;
