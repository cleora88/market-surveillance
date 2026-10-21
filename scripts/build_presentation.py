"""Editable UIR live-project presentation; data is read from recorded evidence."""
import json
from pathlib import Path
from pptx import Presentation
from pptx.util import Inches,Pt
from pptx.dml.color import RGBColor
ROOT=Path(__file__).resolve().parents[1]
NAVY=RGBColor.from_string('14283F');TEAL=RGBColor.from_string('008B8B')
r=Presentation();r.slide_width=Inches(13.333);r.slide_height=Inches(7.5)
def text(slide,x,y,w,h,value,size=25,bold=False,color=NAVY):
    box=slide.shapes.add_textbox(Inches(x),Inches(y),Inches(w),Inches(h));tf=box.text_frame;tf.word_wrap=True
    for i,line in enumerate(value.split('\n')):
        p=tf.paragraphs[0] if i==0 else tf.add_paragraph();p.text=line;p.font.name='Aptos';p.font.size=Pt(size);p.font.bold=bold;p.font.color.rgb=color;p.space_after=Pt(18)
    return box
def slide(title,body,notes=''):
    s=r.slides.add_slide(r.slide_layouts[6]);text(s,.7,.5,12,1,title,32,True);text(s,.8,1.8,11.7,4.8,body,25)
    text(s,.8,7,11,.3,'UIR • Zouhair Eouichak • TP B',11,color=TEAL);s.notes_slide.notes_text_frame.text=notes;return s
s=r.slides.add_slide(r.slide_layouts[6]);s.shapes.add_picture(str(ROOT/'docs/assets/UIR_logo.png'),Inches(.8),Inches(.5),width=Inches(2.5));text(s,.8,2,11.7,2,'Pipeline de cotations boursières\nen temps réel',40,True);text(s,.8,4.7,11,1.5,'Données réelles Finnhub • Analyse continue avec Flink SQL\nZouhair Eouichak | TP B | UIR',25)
slide('Le projet observe de vraies transactions','Réception des transactions US via Finnhub WebSocket.\nCalcul des prix, volumes et alertes en continu.\nVisualisation dans Grafana et historique dans QuestDB.','Le flux principal est réel. Les simulations servent seulement aux tests. La couverture et le délai dépendent des droits du fournisseur.')
slide('Toutes les technologies imposées sont utilisées','WebSocket + Redpanda : collecte et transport durable.\nFlink SQL : validation, fenêtres et règles d’alerte.\nQuestDB + Redis Streams : historique et distribution des alertes.\nDagster + Grafana : orchestration et visualisation.')
slide('Du fournisseur au tableau de bord','Finnhub → WebSocket → Redpanda → Flink SQL\nRésultats → Redpanda → QuestDB → Grafana\nAlertes → Redis Streams → consommateur → QuestDB\nDagster supervise les traitements et les opérations.')
slide('Une minute de transactions devient une bougie','Open / Close : premier et dernier prix selon le temps événement.\nHigh / Low : maximum et minimum observés.\nVolume : somme des quantités réellement échangées.\nUne seule agrégation, même pour une transaction isolée.','Le correctif supprime la jointure de trois résultats de fenêtres. Les identifiants départagent les horodatages identiques. Le watermark reste de cinq secondes.')
slide('Le tableau de bord privilégie les données réelles','Choisir une action et une période.\nLes sessions live sont réunies : redémarrer ne masque plus l’historique.\nLa dernière transaction affiche son horodatage réel.\nUne période sans transaction reste vide : aucun prix inventé.')
slide('Des règles d’alerte explicables','Variation close/open : seuil absolu de 1,5 %.\nVolume par minute : seuil de 20 000 titres.\nChaque alerte conserve règle, valeur, seuil et statut.\nSpread : disponible dans les tests, pas dans ce flux de transactions.','Ne pas présenter une alerte simulée comme un incident réel. Le flux Finnhub utilisé ne fournit pas de bid/ask.')
slide('Fiabilité et orchestration','Redpanda conserve les messages pour reprise.\nFlink utilise des checkpoints ; les puits dédupliquent les écritures.\nRedis Streams : groupes, accusés et reprise des messages en attente.\nDagster : supervision, qualité, synthèses et rejeu.','Pas de garantie exactement une fois entre tous les systèmes. Une reprise complète peut relire l’historique et provoquer un rattrapage.')
slide('Validation : réel et tests restent distincts','24 tests automatisés réussis.\nRégression : action isolée, ordre événementiel et plusieurs symboles.\nTest complet : doublons, retard, bougie et trois règles d’alerte.\n21 requêtes Grafana exécutées sans erreur.','Le test de spread emploie des quotes artificielles. Les benchmarks historiques utilisent un jeu de test ; ils ne mesurent pas la latence de la bourse.')
live=json.loads((ROOT/'artifacts/live-validation.json').read_text());slide('Vérification des données réellement reçues',f"Source observée : Finnhub.\nActions reçues : {', '.join(live['symbols'])}.\n{live['real_trades']} transactions stockées au moment de la vérification.\nLes bougies enregistrées sont comparées aux transactions sources.",'Instantané local : les nombres augmentent avec le flux. Consulter artifacts/live-validation.json pour la preuve datée.')
s=slide('Démonstration live','1. Sélectionner une action dans Market.\n2. Lire le dernier prix, l’heure et une bougie finalisée.\n3. Inspecter Pipeline, Flink et Dagster.\n4. Montrer les alertes réelles disponibles ou expliquer leur absence.','Si le marché est calme, élargir la période ou rejouer des transactions Finnhub stockées, en annonçant clairement le rejeu historique. Ne pas lancer le simulateur comme démonstration live.')
shot=ROOT/'artifacts/screenshots/live-final.png'
if shot.exists():
    s=r.slides.add_slide(r.slide_layouts[6]);text(s,.7,.4,12,.7,'Grafana — données réelles Finnhub',30,True);from PIL import Image
    w,h=Image.open(shot).size;scale=min(11.8/w,5.7/h);s.shapes.add_picture(str(shot),Inches((13.333-w*scale)/2),Inches(1.3),width=Inches(w*scale),height=Inches(h*scale))
slide('Limites connues et conclusion','Le rythme des mises à jour dépend des transactions reçues.\nLes fenêtres attendent la progression du temps événement.\nPas de carnet d’ordres ni de spread réel avec cet adaptateur.\nLes sept technologies demandées forment un pipeline fonctionnel.','Le projet est un prototype pédagogique local, pas un système de trading ni une garantie de couverture exhaustive des marchés.')
out=ROOT/'output/presentation';out.mkdir(parents=True,exist_ok=True);r.save(out/'UIR_Market_Surveillance_Live.pptx');print(out/'UIR_Market_Surveillance_Live.pptx')
