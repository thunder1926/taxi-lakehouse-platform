"""Create a topic and verify ten produced records can be consumed."""
import json
import subprocess

container = "spikes-kafka-1"
bootstrap = "localhost:9092"
topic = "phase0-smoke"
def run(args, **kwargs):
    return subprocess.run(args, check=True, text=True, capture_output=True, **kwargs)

created = run([
    "docker", "exec", container, "/opt/kafka/bin/kafka-topics.sh",
    "--bootstrap-server", bootstrap, "--create", "--topic", topic, "--if-not-exists",
])
messages = [f"phase0-message-{i}" for i in range(1, 11)]
producer = subprocess.run(
    ["docker", "exec", "-i", container, "/opt/kafka/bin/kafka-console-producer.sh",
     "--bootstrap-server", bootstrap, "--topic", topic],
    input="\n".join(messages) + "\n", text=True, capture_output=True, check=True,
)
consumer = run([
    "docker", "exec", container, "/opt/kafka/bin/kafka-console-consumer.sh",
    "--bootstrap-server", bootstrap, "--topic", topic, "--from-beginning", "--max-messages", "10",
])
consumed = consumer.stdout.splitlines()
stream_topic = "phase0-stream"
run(["docker", "exec", container, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
     bootstrap, "--create", "--topic", stream_topic, "--if-not-exists"])
stream_messages = [f"structured-message-{i}" for i in range(1, 11)]
subprocess.run(
    ["docker", "exec", "-i", container, "/opt/kafka/bin/kafka-console-producer.sh",
     "--bootstrap-server", bootstrap, "--topic", stream_topic],
    input="\n".join(stream_messages) + "\n", text=True, capture_output=True, check=True,
)
result = {"topic": topic, "created_output": created.stdout.strip(), "produced": len(messages),
          "consumed": len(consumed), "messages_match": consumed == messages,
          "consumed_messages": consumed, "consumer_summary": consumer.stderr.strip(),
          "stream_topic": stream_topic, "stream_records_produced": len(stream_messages),
          "stream_records": stream_messages}
print(json.dumps(result, indent=2))
assert result["messages_match"] and result["consumed"] == 10
