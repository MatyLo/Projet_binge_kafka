#!/bin/bash
# Charge les fichiers JSONL dans les topics Kafka.
# Chaque ligne du JSONL a le format : {"key": "...", "value": "...", "ts_ms": ...}
# On extrait la key et la value et on les envoie avec kafka-console-producer.

BOOTSTRAP="localhost:29092"
DATA_DIR="generateurs-v3/data/binge"

load_topic() {
    local topic=$1
    local file=$2
    local count=$(wc -l < "$file" | tr -d ' ')
    echo "⏳ Chargement de $count messages dans $topic..."

    # Extraire key et value de chaque ligne JSON, envoyer avec séparateur ":"
    # Format attendu par kafka-console-producer avec --property parse.key=true
    python3 -c "
import json, sys
for line in open('$file'):
    obj = json.loads(line.strip())
    key = obj.get('key', '')
    value = obj.get('value', '')
    print(f'{key}\t{value}')
" | docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server kafka-1:9092 \
        --topic "$topic" \
        --property "parse.key=true" \
        --property "key.separator=	" 2>/dev/null

    echo "✅ $topic chargé ($count messages)"
}

# Charger le catalogue (topic compacté)
load_topic "binge.catalog" "$DATA_DIR/binge.catalog.jsonl"

# Charger les événements de lecture
load_topic "binge.playback.events" "$DATA_DIR/binge.playback.events.jsonl"

echo ""
echo "🎉 Données chargées ! Vous pouvez lancer l'application."
