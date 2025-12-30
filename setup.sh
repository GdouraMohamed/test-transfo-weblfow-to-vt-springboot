#!/bin/bash

# Script de setup rapide pour le test technique

set -e

echo "🚀 Setup du test technique - Virtual Threads"
echo "============================================="
echo ""

# Vérifie Docker
echo "🔍 Vérification de Docker..."
if ! command -v docker &> /dev/null; then
    echo "❌ Docker n'est pas installé. Veuillez l'installer d'abord."
    exit 1
fi

if ! docker info &> /dev/null; then
    echo "❌ Docker n'est pas démarré. Veuillez le démarrer."
    exit 1
fi
echo "✅ Docker OK"

# Vérifie Java
echo "🔍 Vérification de Java..."
if ! command -v java &> /dev/null; then
    echo "❌ Java n'est pas installé. Veuillez installer Java 21+."
    exit 1
fi

JAVA_VERSION=$(java -version 2>&1 | head -1 | cut -d'"' -f2 | cut -d'.' -f1)
if [ "$JAVA_VERSION" -lt 21 ]; then
    echo "⚠️  Java version $JAVA_VERSION détectée. Java 21+ est recommandé."
else
    echo "✅ Java $JAVA_VERSION OK"
fi

# Vérifie Maven
echo "🔍 Vérification de Maven..."
if ! command -v mvn &> /dev/null; then
    echo "❌ Maven n'est pas installé. Veuillez l'installer."
    exit 1
fi
echo "✅ Maven OK"

# Démarre Docker Compose
echo ""
echo "🐳 Démarrage de Kafka et AKHQ..."
docker-compose up -d

echo ""
echo "⏳ Attente du démarrage de Kafka (30 secondes)..."
sleep 30

echo ""
echo "✅ Setup terminé avec succès!"
echo ""
echo "📝 Prochaines étapes:"
echo "   1. Lire le README.md"
echo "   2. Ouvrir le dossier 'starter/' dans votre IDE"
echo "   3. Lire starter/README.md pour les instructions"
echo "   4. Commencer le test!"
echo ""
echo "🌐 URLs utiles:"
echo "   - AKHQ: http://localhost:8090"
echo ""
echo "🧪 Pour tester l'application:"
echo "   cd starter"
echo "   mvn clean spring-boot:run"
echo ""
echo "   # Dans un autre terminal"
echo "   ./scripts/send-message.sh"
echo ""
echo "Bon courage! 🚀"
