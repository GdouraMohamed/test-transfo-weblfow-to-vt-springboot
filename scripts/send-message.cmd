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
for /f "usebackq tokens=*" %%a in (`powershell -NoProfile -Command "Get-Date -Format 'yyyyMMddHHmm'"`) do set DATETIME=%%a
set MESSAGE_ID=msg-%DATETIME%-%RANDOM_NUM%
set KEY=test-key-%DATETIME%

REM Timestamp ISO 8601 via PowerShell pour la robustesse
for /f "usebackq tokens=*" %%a in (`powershell -NoProfile -Command "Get-Date -Format 'yyyy-MM-ddTHH:mm:ss.fffZ'"`) do set ISO_TIMESTAMP=%%a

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
