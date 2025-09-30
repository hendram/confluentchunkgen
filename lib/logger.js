export function logKafkaEvent(level, message, topic, data, error = null) {
  const logEntry = {
    level,
    timestamp: new Date().toISOString(),
    logger: "kafka-producer",
    message,
    topic,
  };

  if (data) {
    logEntry.payload_size = Buffer.byteLength(JSON.stringify(data), "utf8");
    logEntry.payload_preview = JSON.stringify(data).slice(0, 100);
  }

  if (error) {
    logEntry.error = error.message || error;
  }

  console.log(JSON.stringify(logEntry));
}
