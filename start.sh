#!/bin/bash
set -e

# Colors
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo ""
echo -e "${BLUE}╔══════════════════════════════════════╗${NC}"
echo -e "${BLUE}║       Kafka Explorer Startup         ║${NC}"
echo -e "${BLUE}╚══════════════════════════════════════╝${NC}"
echo ""

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# Check Docker
if ! command -v docker &> /dev/null; then
    echo -e "${RED}✕ Docker not found. Install from https://www.docker.com/products/docker-desktop${NC}"
    exit 1
fi

# Check Java
if ! command -v java &> /dev/null; then
    echo -e "${RED}✕ Java not found. Install Java 21+${NC}"
    exit 1
fi

# Check Maven
if ! command -v mvn &> /dev/null; then
    echo -e "${YELLOW}⚠ Maven not found. Using mvnw wrapper...${NC}"
    MVN="$SCRIPT_DIR/backend/mvnw"
    if [ ! -f "$MVN" ]; then
        echo -e "${RED}✕ Maven wrapper not found. Install Maven from https://maven.apache.org${NC}"
        exit 1
    fi
else
    MVN="mvn"
fi

echo -e "${GREEN}▶ Step 1: Starting Kafka with Docker...${NC}"
cd "$SCRIPT_DIR"
docker compose up -d zookeeper kafka
echo "   Waiting for Kafka to be ready..."
sleep 15

echo -e "${GREEN}▶ Step 2: Creating sample topics and messages...${NC}"
docker compose up kafka-setup
echo ""

echo -e "${GREEN}▶ Step 3: Building Spring Boot backend...${NC}"
cd "$SCRIPT_DIR/backend"
$MVN clean package -DskipTests -q
echo ""

echo -e "${GREEN}▶ Step 4: Starting backend on port 8080...${NC}"
nohup java -jar target/kafka-explorer-backend-1.0.0.jar > /tmp/kafka-explorer.log 2>&1 &
BACKEND_PID=$!
echo "   Backend PID: $BACKEND_PID"
sleep 5

# Check backend started
if ! kill -0 $BACKEND_PID 2>/dev/null; then
    echo -e "${RED}✕ Backend failed to start. Check /tmp/kafka-explorer.log${NC}"
    exit 1
fi

echo -e "${GREEN}▶ Step 5: Opening frontend...${NC}"
FRONTEND="$SCRIPT_DIR/frontend/index.html"

# Open in browser
if command -v open &> /dev/null; then
    open "$FRONTEND"
elif command -v xdg-open &> /dev/null; then
    xdg-open "$FRONTEND"
fi

echo ""
echo -e "${BLUE}╔══════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║           Kafka Explorer is Ready!           ║${NC}"
echo -e "${BLUE}╠══════════════════════════════════════════════╣${NC}"
echo -e "${BLUE}║${NC}  Frontend:  file://$FRONTEND"
echo -e "${BLUE}║${NC}  Backend:   http://localhost:8080"
echo -e "${BLUE}║${NC}  Kafka:     localhost:9092"
echo -e "${BLUE}║${NC}  Backend log: /tmp/kafka-explorer.log"
echo -e "${BLUE}╠══════════════════════════════════════════════╣${NC}"
echo -e "${BLUE}║${NC}  Default env: Local Development (localhost:9092)"
echo -e "${BLUE}╚══════════════════════════════════════════════╝${NC}"
echo ""
echo "To stop: kill $BACKEND_PID && docker compose down"
echo "Log: tail -f /tmp/kafka-explorer.log"
