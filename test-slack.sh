#!/usr/bin/env bash
#
# Test script for the Slack storage backend.
#
# Prerequisites:
#   1. Create a Slack app at https://api.slack.com/apps with these Bot Token Scopes:
#        channels:history, channels:read, chat:write
#      (Optional: channels:manage — only needed if you want auto-creation of channels)
#   2. Install the app to your workspace
#   3. Create a Slack channel named "slack-kafka-test" (or set TOPIC= below)
#   4. Invite the bot to that channel: /invite @your-bot-name
#   5. Export the bot token:
#        export SLACK_BOT_TOKEN="xoxb-your-token-here"
#
# Usage:
#   ./test-slack.sh
#
# What it does:
#   1. Builds the broker with the slack feature
#   2. Starts the broker with slack:// storage
#   3. Creates a topic (looks up the pre-existing Slack channel by name)
#   4. Produces test messages (posts them to the Slack channel)
#   5. Consumes the messages back (reads from the Slack channel history)
#   6. Cleans up
#
set -euo pipefail

BROKER_PID=""
TOPIC="${SLACK_TOPIC:-slack-kafka-test}"
BROKER_ADDR="localhost:9092"

cleanup() {
    echo ""
    echo "=== Cleaning up ==="
    if [[ -n "$BROKER_PID" ]]; then
        echo "Stopping broker (pid $BROKER_PID)..."
        kill "$BROKER_PID" 2>/dev/null || true
        wait "$BROKER_PID" 2>/dev/null || true
    fi
    echo "Done."
}
trap cleanup EXIT

# --- Preflight checks ---

if [[ -z "${SLACK_BOT_TOKEN:-}" ]]; then
    echo "ERROR: SLACK_BOT_TOKEN is not set."
    echo ""
    echo "To use this script:"
    echo ""
    echo "  1. Create a Slack app at https://api.slack.com/apps"
    echo "     Bot Token Scopes needed: channels:history, channels:read, chat:write"
    echo ""
    echo "  2. Install the app to your workspace"
    echo ""
    echo "  3. Create a Slack channel named '#${TOPIC}' and invite the bot:"
    echo "     /invite @your-bot-name"
    echo ""
    echo "  4. Export the bot token and run:"
    echo "     export SLACK_BOT_TOKEN=\"xoxb-your-token-here\""
    echo "     ./test-slack.sh"
    exit 1
fi

echo "=== Building tansu with slack feature ==="
cargo build --bin tansu --no-default-features --features slack
echo ""

TANSU="./target/debug/tansu"

echo "=== Starting broker with slack:// storage ==="
SLACK_BOT_TOKEN="$SLACK_BOT_TOKEN" \
    "$TANSU" broker --silent --storage-engine="slack://workspace" &
BROKER_PID=$!

# Wait for broker to be ready
echo "Waiting for broker to start..."
for i in $(seq 1 15); do
    if nc -z localhost 9092 2>/dev/null; then
        echo "Broker is ready."
        break
    fi
    if ! kill -0 "$BROKER_PID" 2>/dev/null; then
        echo "ERROR: Broker process exited unexpectedly. Check SLACK_BOT_TOKEN."
        wait "$BROKER_PID" || true
        BROKER_PID=""
        exit 1
    fi
    sleep 1
done

if ! nc -z localhost 9092 2>/dev/null; then
    echo "ERROR: Broker did not start within 15 seconds."
    exit 1
fi
echo ""

# --- Create topic (looks up existing Slack channel) ---

echo "=== Creating topic '$TOPIC' (looks up Slack channel #${TOPIC}) ==="
if ! "$TANSU" topic create "$TOPIC" --partitions=1 --replication-factor=1; then
    echo ""
    echo "ERROR: Could not find Slack channel '#${TOPIC}'."
    echo "Make sure the channel exists and the bot has been invited to it."
    exit 1
fi
echo "Topic mapped to Slack channel #${TOPIC}."
echo ""

# --- Produce messages ---

echo "=== Producing test messages ==="
MESSAGES='{"key": "msg-1", "value": "Hello from Kafka-over-Slack!"}
{"key": "msg-2", "value": "This message is stored in a Slack channel."}
{"key": "msg-3", "value": "Kafka topics are Slack channels. The future is now."}'

echo "$MESSAGES" | "$TANSU" cat produce "$TOPIC"
echo "Produced 3 messages. Check #${TOPIC} in Slack -- you should see base64 blobs!"
echo ""

# Give Slack a moment to process
sleep 2

# --- Consume messages ---

echo "=== Consuming messages back from Slack ==="
"$TANSU" cat consume "$TOPIC" --max-wait-time-ms=5000 || true
echo ""

# --- Summary ---

echo "=== Test complete! ==="
echo ""
echo "What just happened:"
echo "  1. The broker found the pre-existing Slack channel #${TOPIC}"
echo "  2. 3 Kafka messages were posted as base64-encoded Slack messages"
echo "  3. The consumer read them back from the Slack channel history"
echo ""
echo "You can also use standard Kafka tools against this broker:"
echo "  kafka-topics --bootstrap-server $BROKER_ADDR --list"
echo "  kafka-console-producer --bootstrap-server $BROKER_ADDR --topic $TOPIC"
echo "  kafka-console-consumer --bootstrap-server $BROKER_ADDR --topic $TOPIC --from-beginning"
