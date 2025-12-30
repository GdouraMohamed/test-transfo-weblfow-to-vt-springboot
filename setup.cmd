@echo off
REM Script de setup rapide pour le test technique

echo 🚀 Setup du test technique - Virtual Threads
echo =============================================
echo.

REM Vérifie Docker
echo 🔍 Vérification de Docker...
docker --version >nul 2>&1
if errorlevel 1 (
    echo ❌ Docker n'est pas installé. Veuillez l'installer d'abord.
    exit /b 1
)

docker info >nul 2>&1
if errorlevel 1 (
    echo ❌ Docker n'est pas démarré. Veuillez le démarrer.
    exit /b 1
)
echo ✅ Docker OK

REM Vérifie Java
echo 🔍 Vérification de Java...
java -version >nul 2>&1
if errorlevel 1 (
    echo ❌ Java n'est pas installé. Veuillez installer Java 21+.
    exit /b 1
)
echo ✅ Java OK

REM Vérifie Maven
echo 🔍 Vérification de Maven...
mvn --version >nul 2>&1
if errorlevel 1 (
    echo ❌ Maven n'est pas installé. Veuillez l'installer.
    exit /b 1
)
echo ✅ Maven OK

REM Démarre Docker Compose
echo.
echo 🐳 Démarrage de Kafka et AKHQ...
docker-compose up -d

echo.
echo ⏳ Attente du démarrage de Kafka (30 secondes)...
timeout /t 30 /nobreak >nul

echo.
echo ✅ Setup terminé avec succès!
echo.
echo 📝 Prochaines étapes:
echo    1. Lire le README.md
echo    2. Ouvrir le dossier 'starter/' dans votre IDE
echo    3. Lire starter/README.md pour les instructions
echo    4. Commencer le test!
echo.
echo 🌐 URLs utiles:
echo    - AKHQ: http://localhost:8090
echo.
echo 🧪 Pour tester l'application:
echo    cd starter
echo    mvn clean spring-boot:run
echo.
echo    # Dans un autre terminal
echo    ..\scripts\send-message.cmd
echo.
echo Bon courage! 🚀

pause
