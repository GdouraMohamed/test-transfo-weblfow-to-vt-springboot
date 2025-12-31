@echo off
REM Script pour envoyer x messages de test au topic Kafka input-topic

setlocal enabledelayedexpansion

set KAFKA_CONTAINER=kafka
set TOPIC=input-topic
set MESSAGE_COUNT=5

REM Vérifie que le container Kafka est en cours d'exécution
docker ps | findstr /C:"%KAFKA_CONTAINER%" >nul 2>&1
if errorlevel 1 (
    echo ❌ Erreur: Le container Kafka n'est pas en cours d'execution
    echo Lancez d'abord: docker-compose up -d
    exit /b 1
)

echo 📤 Envoi de %MESSAGE_COUNT% messages vers le topic '%TOPIC%'...
echo.

FOR /L %%i IN (1,1,%MESSAGE_COUNT%) DO (

    REM Génère timestamp
    for /f "usebackq tokens=*" %%a in (`powershell -NoProfile -Command "Get-Date -Format 'yyyyMMddHHmmssfff'"`) do set DATETIME=%%a
    for /f "usebackq tokens=*" %%a in (`powershell -NoProfile -Command "Get-Date -Format 'yyyy-MM-ddTHH:mm:ss.fffZ'"`) do set ISO_TIMESTAMP=%%a

    set MESSAGE_ID=msg-!DATETIME!-%%i
    set KEY=test-key-%%i

    set MESSAGE={"id":"!MESSAGE_ID!","content":"Load test %%i","timestamp":"!ISO_TIMESTAMP!","status":"NEW"}

    echo !KEY!:!MESSAGE! | docker exec -i %KAFKA_CONTAINER% kafka-console-producer ^
        --bootstrap-server localhost:9092 ^
        --topic %TOPIC% ^
        --property "parse.key=true" ^
        --property "key.separator=:"

    if %%i==1 echo → message 1 envoyé
    if %%i==100 echo → message 100 envoyé
    if %%i==500 echo → message 500 envoyé
    if %%i==1000 echo → message 1000 envoyé
)

echo.
echo ✅ %MESSAGE_COUNT% messages envoyés avec succès
echo.
echo 💡 À vérifier :
echo    - Logs application (virtual=true)
echo    - Pas de lag Kafka
echo    - ACK dans output-topic

endlocal
