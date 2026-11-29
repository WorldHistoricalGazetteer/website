# place#90: Place Portal biome / ecoregion Wikipedia links, inventory (2026-11-29)

## Source and denominator

Labels are the `label` property of the `biomes` and `ecoregions` source-layers of the WWF tileset `https://tiles.whgazetteer.org/data/ecoregions.json` (wwf-ecoregions.mbtiles), which is what `portal.js` reads via `queryRenderedFeatures`. The tilestats in that TileJSON give the distinct-value counts (biomes label: 14; ecoregions label: 827) but list only the first 100 values, so the labels were collected by decoding tiles: z0 (1 tile, 799 ecoregion labels), all of z3 (64 tiles, 826), and 4 tiles over the San Félix-San Ambrosio Islands (z5-z8) which supplied the 827th (NT0403). 69 tile requests in total, Origin header set. The collected counts equal the tilestats counts, so the list is complete for the tileset as served on 2026-11-29. Committed as `scripts/data/ecoregion-labels.json`.

Denominator: **841 labels = 14 biomes + 827 ecoregions** (the 827 include the two non-ecoregion WWF classes `Lake` and `Rock and Ice`).

## Method

Each label was run through `wikipediaSlug` (biomes lowercased after the first letter, ecoregions `keepCase`) and checked against the en.wikipedia.org MediaWiki API (`action=query&redirects=1&prop=pageprops`, batches of 50, UA `whg-link-check/1.0 (place#90)`, 1 s between requests). Failures and suspicious redirects were then probed with variants (sentence case, `X (ecoregion)`, `várzea` for `varzeá`, Oxford comma) and `list=search` on `label + " ecoregion"`. A search hit was taken only if it shared the label's distinctive words, and every lookup title was re-confirmed as an existing, non-redirect, non-disambiguation article whose first sentence describes the ecoregion/biome. About 172 API requests in all.

## Classification of the generated slug

| Class | Biomes | Ecoregions |
|---|---:|---:|
| Exists directly | 8 | 523 |
| Redirects to an ecoregion/biome article | 4 | 199 |
| Redirects to a broader or differently-named article (works; see list) | 0 | 78 |
| Redirects to a section of a broader article (works; lands on the section) | 0 | 8 |
| Missing (404) | 2 | 16 |
| Disambiguation page | 0 | 1 |
| Generic non-ecoregion page | 0 | 2 |
| **Total** | 14 | 827 |

"Broader" is a heuristic flag (the target title lacks a distinctive word of the label, or has no ecological word at all), reviewed by hand; it includes harmless renames (Appenine -> Apennine, Orissa -> Odisha, WWF 2017 renames) as well as real broadening (Sahelian Acacia savanna -> Sahel, Rapa Nui subtropical broadleaf forests -> Easter Island). These links do not 404; they are degraded, not broken.

## Lookup `whg/webpack/js/ecoregionWikipedia.json`: 22 entries (16 titles, 6 null)

| Label (tiles) | Wikipedia title | Why |
|---|---|---|
| Cantebury-Otago tussock grasslands | Canterbury–Otago tussock grasslands | slug 404 |
| Espinal | Argentine Espinal | slug is a disambiguation page |
| Galápagos Islands scrubland mosaic | Galápagos Islands xeric scrub | slug 404 |
| Goadavari-Krishna mangroves | Godavari–Krishna mangroves | slug 404 |
| Gurupa varzeá | Gurupa várzea | slug 404 |
| Iquitos varzeá | Iquitos várzea | slug 404 |
| Marajó varzeá | Marajó várzea | slug 404 |
| Mediterranean Forests, Woodlands & Scrub | Mediterranean forests, woodlands, and scrub | slug 404 |
| Monte Alegre varzeá | Monte Alegre várzea | slug 404 |
| Northern Mesoamerican Pacific mangroves | Northern Mesoamerican Pacific Coast Mangroves | slug 404 |
| Purus varzeá | Purus várzea | slug 404 |
| Sahara desert | Sahara Desert (ecoregion) | slug redirects to the broad article; dedicated one exists |
| St. Peter and St. Paul rocks | Saint Peter and Saint Paul Archipelago | slug 404 |
| Temperate Conifer Forests | Temperate coniferous forest | slug 404 |
| Tyrrhenian-Adriatic Sclerophyllous and mixed forests | Tyrrhenian–Adriatic sclerophyllous and mixed forests | slug 404 |
| Western Himalayan alpine shrub and Meadows | Western Himalayan alpine shrub and meadows | slug 404 |

## Unresolved (null in the lookup: name shown, no link)

- **Caribbean shrublands**: slug 404; no article found by variants or search
- **Lake**: generic WWF class, not an ecoregion (slug lands on the general article `Lake`)
- **Rock and Ice**: generic WWF class, not an ecoregion (slug redirects to `Rock & Ice`, an unrelated article)
- **South Island temperate forests**: slug 404; no article found by variants or search
- **Southern Atlantic mangroves**: slug 404; no article found by variants or search
- **Southern Mesoamerican Pacific mangroves**: slug 404; no article found by variants or search

Notes: `Southern Mesoamerican Pacific mangroves` was deliberately NOT mapped to the top search hit (`Northern Mesoamerican Pacific Coast Mangroves`, a different ecoregion). `Canadian Aspen forests and parklands` was not remapped to the search hit `Canadian Aspen Forests and Parklands` because that article is a One Earth bioregion; the existing redirect (`Aspen parkland`) is kept.

## Redirects to a section of a broader article (left as generated; Wikipedia keeps the fragment)

- Buru rain forests -> Buru#Flora and fauna
- Drakensberg alti-montane grasslands and woodlands -> Drakensberg#Ecology
- Drakensberg montane grasslands, woodlands and forests -> Drakensberg#Ecology
- Fiordland temperate forests -> Fiordland#Ecology
- Louisiade Archipelago rain forests -> Louisiade Archipelago#Louisiade Archipelago rain forests
- Mascarene forests -> Mascarene Islands#Flora
- Nullarbor Plains xeric shrublands -> Nullarbor Plain#Biogeography
- Sundarbans freshwater swamp forests -> Sundarbans#Ecoregions

## Redirects flagged as broader or renamed (left as generated, except Sahara desert)

- Aldabra Island xeric scrub -> Aldabra
- Appenine deciduous montane forests -> Apennine deciduous montane forests
- Arabian Desert and East Sahero-Arabian xeric shrublands -> Arabian Desert
- Bahamian pine mosaic -> Bahamian pineyards
- Bahamian-Antillean mangroves -> Greater Antilles mangroves
- Baluchistan xeric woodlands -> Balochistan xeric woodlands
- Beni savanna -> Llanos de Moxos
- Brigalow tropical savanna -> Brigalow Belt
- Campos Rupestres montane savanna -> Campos rupestres
- Canadian Aspen forests and parklands -> Aspen parkland
- Caspian Hyrcanian mixed forests -> Hyrcanian forests
- Chhota-Nagpur dry deciduous forests -> Chota Nagpur Plateau
- Dry Chaco -> Gran Chaco
- East African halophytics -> Lake Natron
- Eastern Australia mulga shrublands -> Mulga Lands
- Eastern Zimbabwe montane forest-grassland mosaic -> Eastern Highlands
- Ethiopian xeric grasslands and shrublands -> Djibouti xeric shrublands
- Etosha Pan halophytics -> Etosha Pan
- Eyre and York mallee -> Eyre Yorke Block
- Fernando de Noronha-Atol das Rocas moist forests -> Fernando de Noronha
- Flint Hills tall grasslands -> Flint Hills
- Florida sand pine scrub -> Florida scrub
- Granitic Seychelles forests -> Granitic Seychelles
- Guianan freshwater swamp forests -> Paramaribo swamp forests
- Highveld grasslands -> Highveld
- Ile Europa and Bassas da India xeric scrub -> Europa Island
- Islas Revillagigedo dry forests -> Revillagigedo Islands
- Jarrah-Karri forest and shrublands -> Warren bioregion
- Jian Nan subtropical evergreen forests -> Jiang Nan subtropical evergreen forests
- Junggar Basin semi-desert -> Dzungaria
- Kamchatka-Kurile taiga -> Kamchatka Taiga
- Kaokoveld desert -> Kaokoveld
- Kinabalu montane alpine meadows -> Mount Kinabalu
- Klamath-Siskiyou forests -> Klamath Mountains (ecoregion)
- Low Monte -> Argentine Monte
- Lowland fynbos and renosterveld -> Fynbos
- Marielandia Antarctic tundra -> Antarctic Peninsula
- Mato Grosso seasonal forests -> Mato Grosso tropical dry forests
- Maudlandia Antarctic desert -> East Antarctica
- Mediterranean acacia-argania dry woodlands and succulent thickets -> Mediterranean Acacia–Argania dry woodlands
- Mid-Continental Canadian forests -> Mid-Canada Boreal Plains Forests
- Mitchell grass downs -> Mitchell Grass Downs
- Montane fynbos and renosterveld -> Fynbos
- Murray-Darling woodlands and mallee -> Murray Darling Depression
- Namib desert -> Namib
- Nebraska Sand Hills mixed grasslands -> Sandhills (Nebraska)
- Northern tall grasslands -> Northern Tallgrass Prairie
- Northwestern thorn scrub forests -> Aravalli West Thorn Scrub Forests
- Novosibirsk Islands arctic desert -> New Siberian Islands
- Nujiang Langcang Gorge alpine conifer and mixed forests -> Nujiang Lancang Gorge alpine conifer and mixed forests
- Orissa semi-evergreen forests -> Odisha semi-evergreen forests
- Palouse grasslands -> Palouse
- Pantepui -> Tepui
- Piney Woods forests -> Piney Woods
- Queen Charlotte Islands -> Haida Gwaii
- Rakiura Island temperate forests -> Stewart Island
- Rann of Kutch seasonal salt marsh -> Rann of Kutch
- Rapa Nui subtropical broadleaf forests -> Easter Island
- Rio Negro campinarana -> Campinarana
- Sahara desert -> Sahara (now in lookup)
- Saharan flooded grasslands -> Sudd
- Sahelian Acacia savanna -> Sahel
- South Appenine mixed montane forests -> South Apennine mixed montane forests
- Southern Africa bushveld -> Bushveld
- Southwest Australia woodlands -> Jarrah Forest
- Sumba deciduous forests -> Sumba
- Sundarbans mangroves -> Sundarbans
- Taklimakan desert -> Taklamakan Desert
- Texas blackland prairies -> Texas Blackland Prairies
- Tigris-Euphrates alluvial salt marsh -> Mesopotamian Marshes
- Tocantins/Pindare moist forests -> Tocantins–Araguaia–Maranhão moist forests
- Trans-Baikal Bald Mountain tundra -> Transbaikal Bald Mountain tundra
- Trans-Baikal conifer forests -> Transbaikal conifer forests
- Ural montane forests and tundra -> Urals montane tundra and taiga
- Western Siberian hemiboreal forests -> West Siberian broadleaf and mixed forests
- Wrangel Island arctic desert -> Wrangel Island
- Zambezian Cryptosepalum dry forests -> Zambezian evergreen dry forests
- Zambezian halophytics -> Makgadikgadi Pan

## Not verified

- Wikipedia changes: this is a snapshot of 2026-11-29; titles can be moved or redirects retargeted later.
- The 199 + 4 plain redirects were accepted on the heuristic alone (target shares the label's distinctive words); not read individually.
- Not checked in a browser after the change; `npm run test:wikipedia-slug` exercises the lookup logic only.
- A re-tiling of the WWF data could change labels; the check fails if a lookup key is no longer a label in `scripts/data/ecoregion-labels.json`, but that file must be regenerated by hand from the tiles.
