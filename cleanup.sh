#!/bin/bash

# Script pour nettoyer l'environnement Docker

echo "🧹 Nettoyage de l'environnement..."
echo ""

echo "🛑 Arrêt des containers, suppression des volumes et réseaux orphelins..."
docker-compose down -v --remove-orphans


echo ""
echo "✅ Nettoyage terminé!"
echo ""
echo "Pour redémarrer: ./setup.sh"
