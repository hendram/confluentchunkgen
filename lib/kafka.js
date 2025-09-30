// lib/kafka.js
import { handleResult, directToLLM } from "./processor.js";
import eventBus from "./events.js";
import dotenv from "dotenv";
import { fileURLToPath } from "url";
import path from "path";
import fetch from "node-fetch";
import { EventSource } from "eventsource";
import pkg from "@confluentinc/kafka-javascript";
import fs from "fs";
import { logKafkaEvent } from "./logger.js";
import { AvroSerializer, SerdeType, SchemaRegistryClient } from "@confluentinc/schemaregistry";
import https from "https"; 
import avro from "avsc";

const { Kafka } = pkg.KafkaJS;

// Recreate __dirname in ESM
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config({ path: path.resolve(__dirname, "../.env") });

const agent = new https.Agent({
  keepAlive: true,
  maxSockets: 50,      // optional, tune for concurrent requests
  keepAliveMsecs: 60000, // optional, keep connections alive for 60s
  autoSelectFamily: false
});

const registry = new SchemaRegistryClient({
   baseURLs: [`${process.env.SR_URL}`],
   basicAuthCredentials: {
    credentialsSource: 'USER_INFO',
    userInfo: `${process.env.SR_KEY}:${process.env.SR_SECRET}`
  },
 });

registry.axiosClient.defaults.httpsAgent = agent;

async function getSchemaById(registry, id) {
  // This matches what SchemaRegistryClient internally does
  const response = await registry.restService.handleRequest(`/schemas/ids/${id}`, 'GET');
  return JSON.parse(response.data.schema);
}

function extractSchemaIdAndPayload(buffer) {
  if (buffer[0] !== 0) throw new Error("Invalid magic byte");
  const schemaId = buffer.readUInt32BE(1); // bytes 1-4
  const payload = buffer.slice(5);         // rest of the buffer
  return { schemaId, payload };
}

async function deserializeMessage(buffer, registry) {
  const { schemaId, payload } = extractSchemaIdAndPayload(buffer);

  // Get schema from Schema Registry (with cache)
    const schemaJson = await getSchemaById(registry, schemaId);
  const schema = avro.Type.forSchema(schemaJson);

  // Deserialize payload
  const decoded = schema.fromBuffer(payload);
  return decoded;
}

// Producer
function readConfig(fileName) {
  const data = fs.readFileSync(fileName, "utf8").toString().split("\n");
  return data.reduce((config, line) => {
    const [key, value] = line.split("=");
    if (key && value) config[key.trim()] = value.trim();
    return config;
  }, {});
}

const config = readConfig("client.properties");


// ✅ create producer
function createProducer(config) {
   const kafka  = new Kafka()
   return kafka.producer(config);
}

function detectSchema(data) {
  console.log("data", data);
  if (data && data.query && data.query.corporate && data.query.topic) return "fromscrap-corporate";
  if (data && data.searched && data.searchEngine) return "fromscrap-searched";
  if (data && data.onlyforsite) return "fromscrap-onlyforsite";
  throw new Error("Unknown message format");
}

 const avroSerializerConfig = { useLatestVersion: true };

 const serializer = new AvroSerializer(
   registry,
   SerdeType.VALUE,
   avroSerializerConfig
 );

export async function sendMessage(data) {
   const producer = createProducer(config);
   const topic = data && data.links ? "toflink" : "fromscrap";
   const value = await serializer.serialize(detectSchema(data), data);
   console.log("value", value);

 try {
    await producer.connect();
      await producer.send({
      topic,
      messages: [{ value }],
    });
  
 logKafkaEvent("INFO", "Message sent successfully", topic, data);

  } catch (err) {
logKafkaEvent("ERROR", "Failed to send message", topic, data, err);
   }
   finally {
    producer.disconnect();
   };
  }


// Consumer

async function startConsumer(config) {
 
  const consumer = new Kafka().consumer({
    ...config,
    kafkaJS: { groupId: "nodejs-group-1",  fromBeginning: true },
  });

 const disconnect = () => {
    consumer.commitOffsets().finally(() => consumer.disconnect());
  };   
 
  process.on("SIGTERM", disconnect);
  process.on("SIGINT", disconnect);

  await consumer.connect();
  await consumer.subscribe({ topic: "toscrap-results" });
  await consumer.subscribe({ topic: "fromflink" });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        
      if (topic === "toscrap-results") {
      const data = await deserializeMessage(message.value, registry);

        if (data && data.resultscorporate && data.resultscorporate.corporate && data.resultscorporate.corporate.length > 0) {
          handleResult(data);
        } else if (data && data.resultssite && data.resultssite.length > 0) {
          directToLLM(data);
        } else if (Array.isArray(data.links) && data.links.length > 0) {
          await sendMessage(data);
        }
     }
            if (topic === "fromflink") {
      data = await deserializeMessage(message.value, registry);
       
//do something later
         }
      } catch (err) {
        console.error("Kafka consumer error:", err);
      }
    },
  });
}

  await startConsumer(config);
