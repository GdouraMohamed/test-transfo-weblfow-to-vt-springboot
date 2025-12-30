@echo off
REM Script pour envoyer un message de test au topic Kafka input-topic

setlocal enabledelayedexpansion

set KAFKA_CONTAINER=kafka
set TOPIC=input-topic

REM Vérifie que le container Kafka est en cours d'exécution
docker ps | findstr /C:"%KAFKA_CONTAINER%" >nul 2>&1
if errorlevel 1 (
    echo ❌ Erreur: Le container Kafka n'est pas en cours d'execution
    echo Lancez d'abord: docker-compose up -d
    exit /b 1
)

REM Génère un ID unique pour le message
set /a RANDOM_NUM=%RANDOM%
for /f "tokens=2-4 delims=/ " %%a in ('date /t') do (set DATE=%%c%%a%%b)
for /f "tokens=1-2 delims=: " %%a in ('time /t') do (set TIME=%%a%%b)
set MESSAGE_ID=msg-%DATE%%TIME%-%RANDOM_NUM%
set KEY=test-key-%DATE%%TIME%

REM Timestamp ISO 8601 (approximatif)
for /f "tokens=1-3 delims=/:. " %%a in ("%date%") do set DATESTAMP=%%c-%%a-%%b
for /f "tokens=1-2 delims=:. " %%a in ("%time%") do set TIMESTAMP=%%a:%%b:00
set ISO_TIMESTAMP=%DATESTAMP%T%TIMESTAMP%.000Z

REM Crée le message JSON (sur une ligne)
set MESSAGE={"id": "%MESSAGE_ID%", "content": "Test message from script", "timestamp": "%ISO_TIMESTAMP%", "status": "PENDING"}

echo 📤 Envoi du message au topic '%TOPIC%'...
echo Key: %KEY%
echo Message: %MESSAGE%
echo.

REM Envoie le message via kafka-console-producer (format: key:value sur une ligne)
echo %KEY%:%MESSAGE% | docker exec -i %KAFKA_CONTAINER% kafka-console-producer --bootstrap-server localhost:9092 --topic %TOPIC% --property "parse.key=true" --property "key.separator=:"

if errorlevel 1 (
    echo.
    echo ❌ Erreur lors de l'envoi du message
    exit /b 1
)

echo.
echo ✅ Message envoyé avec succès!
echo.
echo 💡 Conseils:
echo    - Vérifiez les logs de l'application pour voir le traitement
echo    - Consultez AKHQ (http://localhost:8090) pour voir les messages
echo    - Le message ACK devrait apparaître dans le topic 'output-topic'

endlocal
