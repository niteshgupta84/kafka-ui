@echo off
setlocal enabledelayedexpansion

echo.
echo  ╔══════════════════════════════════════╗
echo  ║       Kafka Explorer Startup         ║
echo  ╚══════════════════════════════════════╝
echo.

:: Check Docker
where docker >nul 2>nul
if %errorlevel% neq 0 (
    echo [ERROR] Docker not found. Install from https://www.docker.com/products/docker-desktop
    pause
    exit /b 1
)

:: Check Java
where java >nul 2>nul
if %errorlevel% neq 0 (
    echo [ERROR] Java not found. Install Java 21+ from https://adoptium.net
    pause
    exit /b 1
)

echo [1/4] Starting Kafka with Docker...
docker compose up -d zookeeper kafka
echo     Waiting for Kafka (20 seconds)...
timeout /t 20 /nobreak >nul

echo [2/4] Creating sample topics...
docker compose up kafka-setup
echo.

echo [3/4] Building Spring Boot backend...
cd backend
call mvn clean package -DskipTests -q
if %errorlevel% neq 0 (
    echo [ERROR] Build failed. Check Maven is installed.
    pause
    exit /b 1
)
cd ..

echo [4/4] Starting backend...
start "Kafka Explorer Backend" java -jar backend\target\kafka-explorer-backend-1.0.0.jar

echo.
echo     Waiting for backend startup (8 seconds)...
timeout /t 8 /nobreak >nul

echo.
echo  Opening Kafka Explorer in your browser...
start "" frontend\index.html

echo.
echo  ╔══════════════════════════════════════════════╗
echo  ║           Kafka Explorer is Ready!           ║
echo  ╠══════════════════════════════════════════════╣
echo  ║  Frontend:  frontend\index.html              ║
echo  ║  Backend:   http://localhost:8080            ║
echo  ║  Kafka:     localhost:9092                   ║
echo  ╚══════════════════════════════════════════════╝
echo.
pause
