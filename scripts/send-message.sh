#!/bin/bash

# Script pour envoyer un message de test au topic Kafka input-topic

set -e

KAFKA_CONTAINER="kafka"
TOPIC="input-topic"

# Vérifie que le container Kafka est en cours d'exécution
if ! docker ps | grep -q "$KAFKA_CONTAINER"; then
    echo "❌ Erreur: Le container Kafka n'est pas en cours d'exécution"
    echo "Lancez d'abord: docker-compose up -d"
    exit 1
fi

# Génère un ID unique pour le message
MESSAGE_ID="msg-$(date +%s)-$RANDOM"
KEY="test-key-$(date +%s)"
TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%S.000Z")

# Crée le message JSON (sur une seule ligne pour kafka-console-producer)
MESSAGE="{\"id\":\"$MESSAGE_ID\",\"content\":\"Test message from script\",\"timestamp\":\"$TIMESTAMP\",\"status\":\"PENDING\"}"

echo "📤 Envoi du message au topic '$TOPIC'..."
echo "Key: $KEY"
echo "Message: $MESSAGE"
echo ""

# Envoie le message via kafka-console-producer (format: key:value sur une ligne)
echo "$KEY:$MESSAGE" | docker exec -i $KAFKA_CONTAINER kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic $TOPIC \
    --property "parse.key=true" \
    --property "key.separator=:"

echo ""
echo "✅ Message envoyé avec succès!"
echo ""
echo "💡 Conseils:"
echo "   - Vérifiez les logs de l'application pour voir le traitement"
echo "   - Consultez AKHQ (http://localhost:8090) pour voir les messages"
echo "   - Le message ACK devrait apparaître dans le topic 'output-topic'"
