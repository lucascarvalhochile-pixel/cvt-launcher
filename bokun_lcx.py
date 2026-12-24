"""
Reserva da Bokun vira venda no LCX. Usado por bokun_integration.BokunClient.

Travas:
- so lanca reserva criada depois de BOKUN_CUTOFF; as antigas so aparecem em log de ensaio
- so CONFIRMED, em BRL, com passeio mapeado, data, pax e preco
- procura no LCX por "*bkn* #CODIGO" e pelo codigo da OTA; na duvida, nao lanca
- no maximo 2 tentativas por reserva
"""
import json
import os
import re
import sys
from datetime import datetime, timezone

BOKUN_CUTOFF = os.environ.get("BOKUN_CUTOFF", "2026-12-22T20:00:00+00:00")
MAX_TENTATIVAS = 2

# Passeio da Bokun -> (codigo no LCX, id no LCX, pais, destino). Lido do catalogo do LCX em 22/12/2026.
# Fora da lista de proposito (reserva fica barrada e vai para lancamento manual):
#   1237833 Casillero noite e 1237842 Isla Mujeres: nao existem no catalogo do LCX
#   1237848 Canal Beagle: LCX separa verao e inverno
PASSEIOS = {
    "1237764": ('CHISAN035', 'cml8ned4300509k4lqqgqs5ad', 'Chile', 'Santiago'),  # Andes Panorâmico
    "1237777": ('CHISAN106', 'cml8nep8r00df9k4lei6xvt1x', 'Chile', 'Santiago'),  # Viña del Mar e Valparaiso
    "1237753": ('PERCUS002', 'cml8r0upo00069kx7lsmxfoib', 'Peru', 'Cusco'),  # City Tour Cusco - Manhã
    "1237754": ('PERCUS006', 'cml8r0vdj000i9kx7fp35ec2v', 'Peru', 'Cusco'),  # Machu Picchu Clássico - Com Entrada
    "1237756": ('6418', 'cmmjf3cq20001l804hb91xr48', 'Peru', 'Cusco'),  # Moray Maras
    "1237757": ('6386', 'cmmjfond2000bl104mr1sbuv6', 'Peru', 'Cusco'),  # Lago Titicaca
    "1237758": ('PERCUS010', 'cml8r0w0v000u9kx7sfwsyhfb', 'Peru', 'Cusco'),  # Montanha 7 Cores
    "1237759": ('5951', 'cmmjg8sws0006l6049zwwvv5f', 'Peru', 'Cusco'),  # Super Valle Sagrado
    "1237762": ('PERLIM024', 'cml8r0yc700209kx7byfz2dv4', 'Peru', 'Lima'),  # Islas Ballestas y Desierto Huacachina
    "1237763": ('PERLIM023', 'cml8r0y6c001x9kx7v9fyehmy', 'Peru', 'Lima'),  # City Tour Lima - Manhã
    "1237814": ('CHISAN067', 'cml8nehzu00829k4l0vlbn9p5', 'Chile', 'Santiago'),  # Portillo e Laguna del Inca
    "1237815": ('CHISAN107', 'cml8nepfb00dk9k4l6esj09n2', 'Chile', 'Santiago'),  # Vinícola Alyan
    "1237817": ('CHISAN034', 'cml8necyo004x9k4lur21w0iv', 'Chile', 'Santiago'),  # Andes Full Day - Farellones
    "1237818": ('CHISAN061', 'cml8neh32007i9k4l552yvii5', 'Chile', 'Santiago'),  # Isla Negra, Algarrobo e Undurraga
    "1237819": ('CHISAN071', 'cml8neiri008m9k4l4j2ndn2p', 'Chile', 'Santiago'),  # Safári Rancagua
    "1237820": ('CHISAN1682', 'cmm45sdn10000kv04cpylicn1', 'Chile', 'Santiago'),  # Andes Full Day - Valle Nevado
    "1237824": ('COLSAO079', 'cml8nou5i00av9kzcy2kdue2o', 'Colômbia', 'San Andres'),  # Passeio do Barco Johnny Cay e Aquário Natural
    "1237825": ('CHISAN109', 'cml8nepsa00du9k4lc6lfn991', 'Chile', 'Santiago'),  # Vinícola Concha y Toro Centro del Vinho - Manhã
    "1237827": ('CHISAN116', 'cml8ner2v00et9k4lqd6ew0cp', 'Chile', 'Santiago'),  # Vinícola Undurraga - Tarde
    "1237828": ('CHIATA016', 'cml8ne9rm002j9k4lz6rqdqxp', 'Chile', 'Atacama'),  # Tour Astronômico
    "1237832": ('CHISAN110', 'cml8nepyw00dz9k4lurehxd10', 'Chile', 'Santiago'),  # Vinícola Concha y Toro Marqués - Manhã
    "1237835": ('PERCUS015', 'cml8r0wup00199kx7bltbasyz', 'Peru', 'Cusco'),  # Quadriciclo Montanha 7 Cores - 1 Pessoa
    "1237836": ('2951', 'cmox737ur002pjv04ox9wzs0a', 'Chile', 'Santiago'),  # Sunset Infinitum Valle Nevado
    "1237837": ('CHISAN040', 'cml8nedwh005j9k4l6utz7pzo', 'Chile', 'Santiago'),  # Cajón Del Maipo, Embalse El Yeso e Termas de Colina
    "1237839": ('CHIATA010', 'cml8ne8o4001p9k4ldhy918zw', 'Chile', 'Atacama'),  # Lagunas Escondidas de Baltinache - Manhã
    "1237840": ('CHIATA014', 'cml8ne9eg00299k4lgyswp6ry', 'Chile', 'Atacama'),  # Termas de Puritama - Manhã
    "1237841": ('5444', 'cmme4o5tl0007jr04b8z3nshw', 'Argentina', 'Mendoza'),  # Picnic Gourmet e Visita Clássica a Vinicola Chandon
    "1237843": ('9285', 'cmo0e6hyb0025l104y28z5l43', 'República Dominicana', 'Punta Cana'),  # Isla Saona Catamarán Premium
    "1237844": ('6268', 'cmsw2zbmv000hj50bnjq0zoo4', 'Argentina', 'Buenos Aires'),  # City Tour Buenos Aires - Manhã
    "1237845": ('ARGBUE074', 'cml8gzwhm00ah9kp01zqgrw7f', 'Argentina', 'Buenos Aires'),  # Tigre e Delta Clássico
    "1237846": ('ARGBUE075', 'cml8gzwsr00am9kp0crbg27rc', 'Argentina', 'Buenos Aires'),  # Tigre e Delta Premium
    "1237847": ('ARGUSH083', 'cml8gzz7e00bq9kp0miy00u40', 'Argentina', 'Ushuaia'),  # City Tour trem turístico
    "1237849": ('MEXCAN1004', 'cml8now7d00cb9kzcnmczm2is', 'México', 'Cancún'),  # Chichén Itzá
    "1237850": ('MEXCAN1010', 'cml8nox2s00ct9kzchqt7t6jb', 'México', 'Cancún'),  # Isla Contoy e Isla Mujeres
    "1237852": ('4607', 'cmmjmw49c0009l504ipxf5l6r', 'República Dominicana', 'Punta Cana'),  # Isla Saona VIP
    "1237853": ('COLCAR045', 'cml8nontu00619kzcmm7esuzs', 'Colômbia', 'Cartagena'),  # Rosário Beach em Isla Grande, Ilhas do Rosário
    "1237854": ('ARGBAR017', 'cml8gzd8c002c9kp01pe3plyt', 'Argentina', 'Bariloche'),  # Cerro Tronador e Geleira Negra
    "1392402": ('PERCUS005', 'cml8r0v7m000f9kx7qlz37kng', 'Peru', 'Cusco'),  # Laguna Humantay
    "1392407": ('6451', 'cmnxj8gip000gl504sa8ggp7u', 'Colômbia', 'San Andres'),  # Lancha Compartilhada
    "1392408": ('CHIATA007', 'cml8ne7vk000y9k4lun8ltwsn', 'Chile', 'Atacama'),  # Geyser del Tatio
    "1392451": ('COLCAR012', 'cml8nohqh001g9kzc8aypnms0', 'Colômbia', 'Cartagena'),  # City Tour Chiva - Manhã
    "1392452": ('CHIATA021', 'cml8neaof00389k4lryz2o214', 'Chile', 'Atacama'),  # Valle de la Luna e Pedra do Coyote
    "1392789": ('COLSAO065', 'cml8norlc008x9kzcrwba1dtp', 'Colômbia', 'San Andres'),  # Barco Pontón Compartilhado - Com almoço
    "1392797": ('COLSAO063', 'cml8nor8b008n9kzcigoweul1', 'Colômbia', 'San Andres'),  # Aquanautas - Manhã
    "1392829": ('COLCAR018', 'cml8noirl00269kzcfo1b253q', 'Colômbia', 'Cartagena'),  # Capri Beach Club - Classic
    "1392834": ('COLCAR020', 'cml8noj57002g9kzcdrmq6lef', 'Colômbia', 'Cartagena'),  # Isla Palma + San Bernardo
    "1392840": ('COLCAR050', 'cml8nooqp006q9kzcnghq48tn', 'Colômbia', 'Cartagena'),  # Top 3 ilhas
    "1392844": ('COLCAR006', 'cml8nogsg000u9kzcwu0hsbfz', 'Colômbia', 'Cartagena'),  # Bora Bora Vip
    "1392849": ('COLCAR044', 'cml8nonko005s9kzc23qbena3', 'Colômbia', 'Cartagena'),  # Pao Pao Beach Club
    "1392852": ('COLSAO077', 'cml8notsi00al9kzczbodh47m', 'Colômbia', 'San Andres'),  # Parasail - Manhã
    "1392859": ('CHIATA008', 'cml8ne85e00179k4lq6vqube0', 'Chile', 'Atacama'),  # Lagunas Altiplânicas e Piedras Rojas
    "1392860": ('CHIATA009', 'cml8ne8es001g9k4l2bjrtx6a', 'Chile', 'Atacama'),  # Lagunas Cejar, Tebenquiche e Ojos del Salar
    "1392892": ('1440', 'cmnnurtbe000al204gb19ywk2', 'República Dominicana', 'Punta Cana'),  # Scape Park
    "1392902": ('9810', 'cmmjn15rs000el504rtgwi7d7', 'República Dominicana', 'Punta Cana'),  # Isla Catalina
    "1392905": ('ARGBAR020', 'cml8gze3n002r9kp082gqk9mn', 'Argentina', 'Bariloche'),  # Circuito Chico (8h30 e 14h30)
    "1392925": ('4447', 'cmnngh0iu0007l404to1j5cyy', 'Peru', 'Cusco'),  # Quadriciclo 7 Cores 2 pessoas (preco por reserva)
    "1392934": ('COLSA6288', 'cmmdhfqgl0000l504dkemaiva', 'Colômbia', 'San Andres'),  # Parasail San Andres - Tarde
    "1392947": ('ARGBAR047', 'cml8gznok006m9kp04v4seuov', 'Argentina', 'Bariloche'),  # San Martin de los Andes
    "1392952": ('9837', 'cmnnui0vh0006l704rxmupoh2', 'República Dominicana', 'Punta Cana'),  # City Tour Santo Domingo Premium
    "1392966": ('ARGBAR015', 'cml8gzcod00229kp0owmvp3op', 'Argentina', 'Bariloche'),  # Villa la Angostura e Cerro Bayo
    "1393228": ('CHIATA8219', 'cmm592p3y0000l104ka4r8fut', 'Chile', 'Atacama'),  # Termas de Puritama - Tarde
    "1393229": ('CHIATA024', 'cml8neb7y003n9k4l7zxr6psv', 'Chile', 'Atacama'),  # Vulcao Cerro Toco
    "1393230": ('ARGBAR027', 'cml8gzgpg003q9kp0shbi3iwy', 'Argentina', 'Bariloche'),  # Isla Victoria e Bosque de Arrayanes
    "1393232": ('COLSAO5397', 'cmmdhwsjn000ll504j4u5wve8', 'Colômbia', 'San Andres'),  # Aquanautas - Tarde
    "1393233": ('5298', 'cmnnu415v0001l7041qbd0pex', 'República Dominicana', 'Punta Cana'),  # Parasailing Punta Cana 2 pessoas (lanca pessoas reais)
    "1393244": ('ARGBAR018', 'cml8gzdir002h9kp0g6wvbwft', 'Argentina', 'Bariloche'),  # Circuito Chico e Cerro Catedral
    "1393245": ('ARGBUE060', 'cml8gzsdu008j9kp0z0tr9u6f', 'Argentina', 'Buenos Aires'),  # Colonia Imperdivel sem almoco + City Tour
    "1393246": ('8483', 'cmqaxma560003jl0a1ql5st8e', 'México', 'Cancún'),  # Chichen Itza Classico com Ik-Kil e Suytun
    "1393247": ('5379', 'cmnnqjc920010l704a46l9gch', 'República Dominicana', 'Punta Cana'),  # Coco Bongo Regular (dom, ter, qua, qui)
    "1393254": ('7818', 'cmnnqlcff002hl704ythhh51o', 'República Dominicana', 'Punta Cana'),  # Coco Bongo Regular (sex e sab)
    "1393270": ('2908', 'cmn7olun9000sjs045hdcbvt5', 'Chile', 'Santiago'),  # Andes Sunset
    "1393271": ('CHISAN9206', 'cmm4589db0005jm04xsf7erlz', 'Chile', 'Santiago'),  # Vinícola Concha y Toro Marqués - Tarde
    "1393272": ('3449', 'cmm45eq2w000ajm04ushh7sr0', 'Chile', 'Santiago'),  # Vinícola Concha y Toro Centro del Vinho - Tarde
    "1393273": ('CHISAN7564', 'cmm44vwl80000jm04lw4hff72', 'Chile', 'Santiago'),  # Vinícola Undurraga - Manhã
    "1393274": ('CHISAN033', 'cml8necs3004s9k4lc2zlrp6h', 'Chile', 'Santiago'),  # Amor e Pasta - Tradicional
    "1393275": ('CHISAN032', 'cml8neclp004n9k4laip28x7b', 'Chile', 'Santiago'),  # Amor e Pasta - Premium
    "1393276": ('CHISAN060', 'cml8negwv007d9k4liy9v72ju', 'Chile', 'Santiago'),  # Hop on Hop Off Ônibus Turístico
    "1393278": ('CHISAN039', 'cml8nedrd005g9k4lhobv22ar', 'Chile', 'Santiago'),  # Cajón Del Maipo e Termas de Colina
    "1393279": ('CHISAN038', 'cml8nedm5005d9k4lqo7ul5zh', 'Chile', 'Santiago'),  # Cajón Del Maipo e Embalse El Yeso
    "1393280": ('9108', 'cmp1l0cgh0033l704m9s9pjar', 'Chile', 'Santiago'),  # Monteluz Sunset Experience
    "1393281": ('2927', 'cmuegyn6f000tjk044cf4xx54', 'Chile', 'Santiago'),  # Quadriciclo + Termas com Churrasco Chileno – Cajón del Maipo
    "1393282": ('PERCUS001', 'cml8r0ujl00039kx7wnd467xx', 'Peru', 'Cusco'),  # City tour Cusco - Tarde
    "1393284": ('COLSAO071', 'cml8nosoh009r9kzcedqwi1cx', 'Colômbia', 'San Andres'),  # Mergulho com Cilindro - Manhã
    "1393285": ('COLSA6832', 'cmmdhmxwy0000l104l0eask6y', 'Colômbia', 'San Andres'),  # Mergulho com Cilindro - Tarde
    "1393286": ('COLSAO062', 'cml8nor0k008i9kzc2r979dek', 'Colômbia', 'San Andres'),  # Amanhecer com Snorkel
    "1393287": ('COLSAO064', 'cml8noret008s9kzctikukvm9', 'Colômbia', 'San Andres'),  # Bar Ibiza Sai
    "1393288": ('COLSAO081', 'cml8nouik00b59kzcli4zahge', 'Colômbia', 'San Andres'),  # Semisubmarino - Manhã
    "1393289": ('COLCAR005', 'cml8nogm1000p9kzcnm5m2kyh', 'Colômbia', 'Cartagena'),  # Bora Bora Club
    "1393290": ('5971', 'cmoj4bnnk0003l804diil6yzk', 'Colômbia', 'Cartagena'),  # City Tour Climatizado Completo - Manhã
    "1393291": ('COLCAR011', 'cml8nohl6001d9kzcr23tfody', 'Colômbia', 'Cartagena'),  # City Tour no Ônibus Chiva - Tarde
    "1393292": ('1806', 'cmmjo5vgc0001jy04m8njk53k', 'República Dominicana', 'Punta Cana'),  # Tropical Quads
    "1393293": ('1799', 'cmnnv6mqh000pl504p23e3mlq', 'República Dominicana', 'Punta Cana'),  # Buggies Polaris - 2 Pessoas
    "1393294": ('1465', 'cmnnve52e000cl704z5mloy49', 'República Dominicana', 'Punta Cana'),  # Scooter Subaquática
    "1393295": ('5138', 'cmnnuae9z0001l504gbgxw7jf', 'República Dominicana', 'Punta Cana'),  # Samaná Premium - Full Day
    "1393296": ('8200', 'cmmjmotkf0004l504asdbnsn5', 'República Dominicana', 'Punta Cana'),  # Coco Bongo Front Row
    "1393297": ('5101', 'cmnnqd9ia001bl504eyxmij9d', 'República Dominicana', 'Punta Cana'),  # Coco Bongo Front Row (Sexta, Sábado)
    "1393298": ('CHIATA018', 'cml8nea4s002t9k4ldun6hmmu', 'Chile', 'Atacama'),  # Tour de Bike - Manhã
    "1393299": ('CHIATA020', 'cml8neahs00339k4lvqb1liml', 'Chile', 'Atacama'),  # Vale do Arco-Íris
    "1393300": ('ARGBUE071', 'cml8gzvmh00a29kp0ac81pn1n', 'Argentina', 'Buenos Aires'),  # Tango Porteño Executivo
    "1393312": ('CHIATA9941', 'cmm599f3m0000l804m7cpjxor', 'Chile', 'Atacama'),  # Lagunas Escondidas de Baltinache  - Tarde
    "1393313": ('CHIATA1606', 'cmm59mc4i0000jt04xgvdv8vn', 'Chile', 'Atacama'),  # Trekking de Purilibre - Tarde
    "1393314": ('CHIATA019', 'cml8neaba002y9k4lbe5nktav', 'Chile', 'Atacama'),  # Trekking de Purilibre - Manhã
    "1393315": ('CHIATA013', 'cml8ne97s00249k4lxv002jar', 'Chile', 'Atacama'),  # Sandboard - Manhã
    "1393316": ('4980', 'cmojl260j0001la04y4p7xhg6', 'Chile', 'Atacama'),  # Sandboard - Tarde
    "1393317": ('CHIATA012', 'cml8ne916001z9k4l681hoa87', 'Chile', 'Atacama'),  # Ruta de los Salares
    "1393318": ('CHIATA023', 'cml8neb1g003i9k4las5lkomi', 'Chile', 'Atacama'),  # Vallecito
    "1393319": ('CHIATA6970', 'cmm58v5d20008l704kxiywti0', 'Chile', 'Atacama'),  # Tour de Bike - Tarde
    "1393320": ('CHISAN6706', 'cmm45wcmf000jjm041gvcca6d', 'Chile', 'Santiago'),  # Andes Full Day - El Colorado
    "1393321": ('1573', 'cmo4nqqzh00cpkv044gzh0jxb', 'Chile', 'Santiago'),  # Isla Negra Sunset VIP
    "1393322": ('COLCAR036', 'cml8nom3p004o9kzcl3yjufm8', 'Colômbia', 'Cartagena'),  # Noche Blanca
    "1393323": ('COLCAR034', 'cml8nolqo004e9kzc0450dn13', 'Colômbia', 'Cartagena'),  # Mangata Beach Club
    "1393324": ('1360', 'cmnxjcapo004yk104a1tnz55c', 'Colômbia', 'Cartagena'),  # City Tour no Ônibus Chiva - Noturno
    "1393325": ('COLSAO066', 'cml8norrq00929kzctw69xzkp', 'Colômbia', 'San Andres'),  # Barco Pontón  Compartilhado - Sem almoço
    "1393326": ('COLSA8057', 'cmmdhb55y000bl204wafoigv3', 'Colômbia', 'San Andres'),  # Semisubmarino - Tarde
    "1393327": ('COLSA7333', 'cmmdhjjlg0005l504p2dl9umo', 'Colômbia', 'San Andres'),  # Mergulho com Snorkel - Tarde
    "1393328": ('2615', 'cmnpa8caj001hjp04ud5to18i', 'República Dominicana', 'Punta Cana'),  # Excursão Bavaro Adventure Park
    "1393329": ('2510', 'cmor9xe240041i904opf0jl7e', 'República Dominicana', 'Punta Cana'),  # Cenotes Ojos Indígenas + Avistamento de Animais
    "1393330": ('8971', 'cmora7pc9005il104hutddp6y', 'República Dominicana', 'Punta Cana'),  # Altos de Chavón + Cueva de Las Maravillas
    "1393332": ('1010', 'cmmjfdr1d0006l1048ae8c380', 'Peru', 'Cusco'),  # Quadriciclo Moray y Maras
    "1393333": ('7275', 'cmry1xy1i0001l1044phloylp', 'Peru', 'Cusco'),  # Quadriciclo Montanha 7 Cores + Valle Vermelho - 2 pessoas
    "1393334": ('ARGBUE072', 'cml8gzvwi00a79kp0oka4443g', 'Argentina', 'Buenos Aires'),  # Tango Porteño Platéia
    "1393335": ('ARGBUE073', 'cml8gzw7a00ac9kp05slklv5d', 'Argentina', 'Buenos Aires'),  # Tango Porteño Vip
    "1393336": ('ARGBUE064', 'cml8gztl600939kp0fuerzst7', 'Argentina', 'Buenos Aires'),  # Madero Tango Plateia
    "1393337": ('ARGBUE069', 'cml8gzv24009s9kp0xixqkgs8', 'Argentina', 'Buenos Aires'),  # Tango Piazzolla Platéia
    "1393338": ('2729', 'cmnqc7ex2000fi604crr0574g', 'Argentina', 'Buenos Aires'),  # Bioparque Temaiken
    "1393339": ('ARGBUE055', 'cml8gzqua007u9kp0ucb1waol', 'Argentina', 'Buenos Aires'),  # Campanópolis
    "1393340": ('ARGBUE076', 'cml8gzx4h00ar9kp03c9mrcjz', 'Argentina', 'Buenos Aires'),  # Tour de Estádios
    "1393341": ('ARGBUE077', 'cml8gzxex00aw9kp0v2eim25p', 'Argentina', 'Buenos Aires'),  # Viñedo Gamboa – Full Day
    "1393342": ('ARGBUE058', 'cml8gzrqi00899kp022klrltn', 'Argentina', 'Buenos Aires'),  # Colônia Clássica - Com almoço
    "1393343": ('ARGBAR023', 'cml8gzf1j00369kp03x9y51tq', 'Argentina', 'Bariloche'),  # El Bolson e Lago Puelo
    "1393344": ('ARGBAR016', 'cml8gzcwj00279kp0gufb2f0e', 'Argentina', 'Bariloche'),  # Cerro Catedral
    "1393870": ('COLSAO073', 'cml8not2f00a19kzcoi4v0vca', 'Colômbia', 'San Andres'),  # Noite Branca
    "1393871": ('3121', 'cmww3phkd0023jv08qmnsfe54', 'Colômbia', 'Cartagena'),  # City Tour Climatizado Completo - Tarde
    "1393872": ('CHIATA001', 'cml8ne6lg00009k4lgsdagfrh', 'Chile', 'Atacama'),  # Ancestral Atacama - Manhã
    "1393873": ('8743', 'cmojkljcr0006l9046ciodg4q', 'Chile', 'Atacama'),  # Ancestral Atacama - Tarde
    "1393874": ('ARGBUE061', 'cml8gzsq6008o9kp0o0ss5sai', 'Argentina', 'Buenos Aires'),  # Colônia Wine Experience
    "1393875": ('3505', 'cmnnqqiv2002ml704yhmnpo1w', 'República Dominicana', 'Punta Cana'),  # Coco Bongo - Gold Member
    "1393876": ('6970', 'cmnnqsrdy002rl704t95flrey', 'República Dominicana', 'Punta Cana'),  # Coco Bongo - Gold Member (Sexta e Sábado)
    "1393879": ('5326', 'cmoixymhw0018jp04ziktucy9', 'República Dominicana', 'Punta Cana'),  # Discoteca Imagine Standard
    "1393880": ('5999', 'cmp44h3rt0059l404mt0t2vwz', 'República Dominicana', 'Punta Cana'),  # Buggies Familiar 04 pessoas
    "1393993": ('1572', 'cmo4nmwix007jjr043yx5g5qe', 'Chile', 'Santiago'),  # Isla Negra Sunset
    "1393994": ('ARGBUE067', 'cml8gzuib009i9kp0a4pirn3o', 'Argentina', 'Buenos Aires'),  # Señor Tango Executivo
    "1393995": ('6977', 'cmv8pnagi000li906dzttny0y', 'Argentina', 'Buenos Aires'),  # Tour Noturno – Luzes de Buenos Aires
    "1393997": ('2015', 'cmnqcgetv000si604ifp793xc', 'Argentina', 'Buenos Aires'),  # Parque de La Costa
    "1393999": ('ARGBAR021', 'cml8gzeg3002w9kp0esnfve70', 'Argentina', 'Bariloche'),  # Circuito Grande
    "1394002": ('ARGBAR024', 'cml8gzfmq003b9kp0en2ovgwv', 'Argentina', 'Bariloche'),  # Experiência Rafting Villegas
    "1394004": ('8411', 'cmtha2smr000bl404h32r4a38', 'México', 'Cancún'),  # Cobá, Tulum & Cenote
    "1394005": ('5804', 'cmq2tutxz0003kt0bixnirt0v', 'República Dominicana', 'Punta Cana'),  # El Dorado Water Park
    "1394006": ('4990', 'cmnp9l0el0009jm04ylc76wce', 'República Dominicana', 'Punta Cana'),  # Festa de Catamarã
    "1394007": ('6468', 'cmoiy1jg9002el8049lp2dvgf', 'República Dominicana', 'Punta Cana'),  # Discoteca Imagine Premium
}
# Passeios vendidos por veiculo: no LCX "numberOfPeople" e a quantidade de veiculos (1 quadriciclo = 2 pessoas)
PESSOAS_POR_VEICULO = {"1392925": 2, "1393293": 2, "1393333": 2, "1393880": 4}
BOKUN_TO_LCX = {k: v[0] for k, v in PASSEIOS.items()}

# Machu Picchu tem 2 tarifas: classico (R$ 2527) e panoramico com entrada (R$ 2867 adulto, 2597 crianca)
PANORAMICO = ("PERCUS007", 'cml8r0vjc000l9kx7wcarbqpo', "Peru", "Cusco")


def passeio_lcx(pid, tarifa, preco, pax):
    """(codigo, id, pais, destino) ou None. Sem nome da tarifa, preco acima do classico nao e lancado."""
    if pid == "1237754":
        if "panor" in tarifa or "confort" in tarifa:
            return PANORAMICO
        if "classic" not in tarifa and pax and preco / pax > 2540:
            return None
    return PASSEIOS.get(pid)

_feitas = set()
_tentativas = {}
_avisadas = set()


def _srv():
    """server.py ja carregado (gunicorn server:app). Import tardio evita ciclo."""
    return sys.modules.get("server") or sys.modules["__main__"]


def _uma_vez(chave, msg):
    if chave not in _avisadas:
        _avisadas.add(chave)
        print(msg)


def _ms_para_data(v):
    """Bokun manda epoch em ms (meia-noite UTC do dia do passeio) ou texto ISO."""
    if isinstance(v, (int, float)) and v > 0:
        return datetime.fromtimestamp(v / 1000, timezone.utc).strftime("%Y-%m-%d")
    if isinstance(v, str) and re.match(r"\d{4}-\d{2}-\d{2}", v):
        return v[:10]
    return ""


def _criada_em(b):
    v = b.get("creationDate")
    if isinstance(v, (int, float)) and v > 0:
        return datetime.fromtimestamp(v / 1000, timezone.utc)
    if isinstance(v, str):
        try:
            d = datetime.fromisoformat(v.replace("Z", "+00:00"))
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def _dinheiro(v):
    """Aceita numero, texto ou {"amount": "10.00", "currency": "BRL"}."""
    if isinstance(v, dict):
        v = v.get("amount")
    try:
        return round(float(v or 0), 2)
    except (TypeError, ValueError):
        return 0.0


def forma(o, nivel=0):
    """So os nomes dos campos (sem dado de cliente), para diagnostico no log."""
    if isinstance(o, dict):
        if nivel >= 3:
            return "{..}"
        return {k: forma(v, nivel + 1) for k, v in o.items() if k not in ("customer", "passengers", "answers")}
    if isinstance(o, list):
        return [forma(o[0], nivel + 1)] if o else []
    return type(o).__name__


def _precos_por_fatura(b):
    """Lista de (id da reserva do passeio, id do passeio, valor) da fatura do cliente ou do canal."""
    for chave in ("customerInvoice", "sellerInvoice", "agentInvoice", "supplierInvoice"):
        linhas = []
        for pi in ((b.get(chave) or {}).get("productInvoices") or []):
            valor = _dinheiro(pi.get("totalDiscountedAsMoney")) or _dinheiro(pi.get("totalAsMoney")) or _dinheiro(pi.get("total"))
            pid = str((pi.get("product") or {}).get("id") or "")
            linhas.append((str(pi.get("productBookingId") or ""), pid, valor))
        if any(v for _, _, v in linhas):
            return linhas
    return []


def _preco_do_item(pb, pid, faturas, posicao, total_itens):
    direto = _dinheiro(pb.get("totalPrice")) or _dinheiro(pb.get("totalPriceAsMoney"))
    if direto:
        return direto
    pela_reserva = [v for rid, _, v in faturas if rid and rid == str(pb.get("id"))]
    if len(pela_reserva) == 1:
        return pela_reserva[0]
    # mesma quantidade e mesmo passeio na mesma posicao
    if len(faturas) == total_itens and faturas[posicao][1] in ("", pid):
        return faturas[posicao][2]
    do_passeio = [v for _, p, v in faturas if p and p == pid]
    if len(do_passeio) == 1:
        return do_passeio[0]
    return 0.0


def ler_itens(b):
    """Passeios validos da reserva, aceitando os dois formatos da API."""
    itens = []
    todos = b.get("productBookings") or b.get("activityBookings") or []
    faturas = _precos_por_fatura(b)
    for n, pb in enumerate(todos):
        if str(pb.get("status") or "CONFIRMED").upper() not in ("CONFIRMED", "ARRIVED"):
            continue
        prod = pb.get("product") or pb.get("activity") or {}
        pid = str(prod.get("id") or pb.get("productId") or pb.get("activityId") or "")
        pax = pb.get("totalParticipants") or len(pb.get("passengers") or []) or 0
        tarifa = str(pb.get("rateTitle") or (pb.get("rate") or {}).get("title") or "").lower()
        preco = _preco_do_item(pb, pid, faturas, n, len(todos))
        lcx = passeio_lcx(pid, tarifa, preco, int(pax))
        itens.append({
            "pid": pid,
            "titulo": prod.get("title") or pb.get("title") or "",
            "lcx": lcx,
            "codigo": lcx[0] if lcx else "",
            "data": _ms_para_data(pb.get("startDate")) or _ms_para_data(pb.get("startDateTime")),
            "pax": int(pax),
            "preco": preco,
        })
    return itens


def problemas(b, itens):
    p = []
    if b.get("status") and str(b["status"]).upper() != "CONFIRMED":
        p.append(f"status={b.get('status')}")
    if str(b.get("currency") or "").upper() != "BRL":
        p.append(f"moeda={b.get('currency')}")
    if not itens:
        p.append("sem passeio valido")
    for i in itens:
        for campo in ("codigo", "data", "pax", "preco"):
            if not i[campo]:
                p.append(f"{campo} vazio (produto {i['pid'] or '?'})")
    return p


def existe_no_lcx(lcx, cc, externo=""):
    """True se ja existe OU se nao deu pra conferir."""
    if not lcx.logged_in and not lcx.login():
        return True
    base = _srv().LCX_BASE
    try:
        for termo in [cc] + ([externo] if len(externo) >= 6 else []):
            r = lcx.session.get(f"{base}/dashboard/vendas", params={"search": termo},
                                headers={"Accept": "text/html"}, timeout=20, allow_redirects=False)
            if r.status_code != 200:
                lcx.logged_in = False
                print(f"[BOKUN] LCX HTTP {r.status_code} ao conferir #{cc}, nao lanco agora")
                return True
            tem_venda = re.search(r'href="/dashboard/vendas/cm[a-z0-9]+"', r.text)
            if re.search(rf"\*bkn\*\s*#{re.escape(cc)}(?![\w-])", r.text, re.I) or (termo == externo and tem_venda):
                return True
    except Exception as e:
        print(f"[BOKUN] erro ao conferir #{cc} no LCX: {type(e).__name__}, nao lanco agora")
        return True
    return False


def montar_venda(b, itens):
    cc = b["confirmationCode"]
    cli = b.get("customer") or {}
    nome = f"{cli.get('firstName') or ''} {cli.get('lastName') or ''}".strip() or "Cliente Bokun"
    fone = cli.get("phoneNumber") or cli.get("mobile") or ""
    externo = str(b.get("externalBookingReference") or "")
    canal = (b.get("channel") or {}).get("title") or (b.get("agent") or {}).get("title") or "Bokun"
    out = []
    for i in itens:
        _, tid, pais, cidade = i["lcx"]
        item = {"country": pais, "city": cidade, "tourName": i["titulo"] or i["codigo"],
                "priceTier": "ADULT", "numberOfPeople": -(-i["pax"] // PESSOAS_POR_VEICULO.get(i["pid"], 1)), "tourDate": i["data"],
                "price": i["preco"], "isGift": False}
        item["tourId"] = tid
        out.append(item)
    total = round(sum(i["preco"] for i in itens), 2)
    datas = sorted(i["data"] for i in itens)
    pax = max(i["pax"] for i in itens)
    notas = [f"Reserva Bokun #{cc}", f"Canal: {canal}", f"Preco cheio: R$ {total:.2f}",
             "Codigos: " + ", ".join(i["codigo"] for i in itens)]
    if externo:
        notas.append(f"Ref. da OTA: {externo}")
    return {
        "customer": {"name": f"{nome} *bkn* #{cc}", "email": cli.get("email") or "", "cpfPassport": "", "whatsapp": fone},
        "tripCountry": out[0]["country"], "tripCity": out[0]["city"], "meetingPoint": "",
        "tripStartDate": datas[0], "tripEndDate": datas[-1], "numberOfPeople": pax,
        "status": "PENDING", "items": out,
        "payments": [{"method": "CASH", "amount": total, "status": "pending"}],
        "participants": [{"name": nome, "email": cli.get("email") or "", "cpfPassport": "",
                          "whatsapp": fone, "dietaryRestrictionLabel": []}],
        "notes": " | ".join(notas),
        # LCX nao tem origem Viator/Bokun; o canal vai nas observacoes
        "saleOriginId": "sale_origin_getyourguide" if "getyourguide" in canal.lower().replace(" ", "") else "sale_origin_b2b_agencia_parceira", "saleType": "B2B", "saleReferralType": "NAO",
    }


def processar(reservas):
    lcx = _srv().lcx_client
    corte = datetime.fromisoformat(BOKUN_CUTOFF)
    ensaio_geral = os.environ.get("BOKUN_ENSAIO") == "1"
    n = dict(novas=0, lancadas=0, ja=0, barradas=0, erros=0)
    for b in reservas:
        cc = b.get("confirmationCode") or ""
        if not cc or cc in _feitas:
            continue
        itens = ler_itens(b)
        prob = problemas(b, itens)
        criada = _criada_em(b)
        resumo = "; ".join(f"{i['pid']}>{i['codigo']} {i['data']} {i['pax']}pax R${i['preco']}" for i in itens)
        if criada is None or criada < corte or ensaio_geral:
            _uma_vez(cc, f"[BOKUN][ENSAIO] #{cc} criada={criada} {resumo} problemas={prob}")
            fat = (b.get("customerInvoice") or {}).get("productInvoices")
            _uma_vez("forma", f"[BOKUN][FORMA] fatura={json.dumps(forma(fat))[:2500]}")
            print(f"[BOKUN][ENSAIO] #{cc} faturas={_precos_por_fatura(b)} total={_dinheiro((b.get('customerInvoice') or {}).get('totalAsMoney'))}")
            continue
        n["novas"] += 1
        if prob:
            n["barradas"] += 1
            _uma_vez(cc + str(prob), f"[BOKUN][ATENCAO] #{cc} NAO lancada: {prob} {resumo}")
            if itens and ("a" + cc) not in _avisadas:
                _avisadas.add("a" + cc)
                _srv().record_alert("BOKUN_BARRADA", f"Reserva Bokun #{cc} precisa de lancamento manual", str(prob))
            continue
        if _tentativas.get(cc, 0) >= MAX_TENTATIVAS:
            n["erros"] += 1
            continue
        if existe_no_lcx(lcx, cc, str(b.get("externalBookingReference") or "")):
            n["ja"] += 1
            continue
        _tentativas[cc] = _tentativas.get(cc, 0) + 1
        # metodo da classe: o wsgi_b2b troca o da instancia e carimba origem Civitatis
        res = type(lcx).create_sale(lcx, montar_venda(b, itens)) or {}
        if re.search(r'"success"\s*:\s*false', str(res.get("response") or "")):
            res = {"success": False, "error": res.get("response")}
        if res.get("success"):
            _feitas.add(cc)
            n["lancadas"] += 1
            print(f"[BOKUN] #{cc} LANCADA no LCX")
        else:
            n["erros"] += 1
            print(f"[BOKUN] #{cc} falhou ao criar: {str(res.get('error'))[:200]}")
            if _tentativas[cc] >= MAX_TENTATIVAS:
                _srv().record_alert("BOKUN_FALHOU", f"Reserva Bokun #{cc} nao entrou no LCX", str(res.get("error"))[:300])
    print("[BOKUN] " + " ".join(f"{k}={v}" for k, v in n.items()) + f" total_lido={len(reservas)}")
    return n
