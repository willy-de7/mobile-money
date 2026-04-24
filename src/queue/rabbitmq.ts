import amqp, { AmqpConnectionManager, ChannelWrapper } from "amqp-connection-manager";
import { ConfirmChannel, Message } from "amqplib";
import { context, propagation, trace, SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { tracer } from "../tracer";

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";

export const EXCHANGES = {
  TRANSACTIONS: "transactions.topic",
};

export const ROUTING_KEYS = {
  TRANSACTION_PROCESS: "transaction.process",
  TRANSACTION_COMPLETED: "transaction.completed",
  TRANSACTION_FAILED: "transaction.failed",
};

export const QUEUES = {
  TRANSACTION_PROCESSING: "transaction-processing-queue",
};

class RabbitMQManager {
  private connection: AmqpConnectionManager;
  private channelWrapper: ChannelWrapper;

  constructor() {
    this.connection = amqp.connect([RABBITMQ_URL]);
    this.connection.on("connect", () => console.log("Connected to RabbitMQ"));
    this.connection.on("disconnect", (err) => console.error("Disconnected from RabbitMQ", err.err));

    this.channelWrapper = this.connection.createChannel({
      json: true,
      setup: async (channel: ConfirmChannel) => {
        await Promise.all([
          channel.assertExchange(EXCHANGES.TRANSACTIONS, "topic", { durable: true }),
          channel.assertQueue(QUEUES.TRANSACTION_PROCESSING, { durable: true }),
          channel.bindQueue(
            QUEUES.TRANSACTION_PROCESSING,
            EXCHANGES.TRANSACTIONS,
            ROUTING_KEYS.TRANSACTION_PROCESS
          ),
        ]);
      },
    });
  }

  async publish(exchange: string, routingKey: string, data: any) {
    const carrier: Record<string, string> = {};
    propagation.inject(context.active(), carrier);

    try {
      await this.channelWrapper.publish(exchange, routingKey, data, {
        persistent: true,
        headers: carrier,
      });
      console.log(`[RabbitMQ] Published message to ${exchange} with key ${routingKey}`);
    } catch (error) {
      console.error(`[RabbitMQ] Failed to publish message:`, error);
      throw error;
    }
  }

  async consume<T>(
    queue: string,
    onMessage: (data: T, msg: Message) => Promise<void>,
    concurrency: number = 5
  ) {
    await this.channelWrapper.addSetup(async (channel: ConfirmChannel) => {
      await channel.prefetch(concurrency);
      await channel.consume(queue, async (msg) => {
        if (msg) {
          // Extract trace context from message headers to continue the distributed trace
          const carrier = (msg.properties.headers || {}) as Record<string, string>;
          const parentCtx = propagation.extract(context.active(), carrier);

          const span = tracer.startSpan(
            `rabbitmq.consume ${queue}`,
            {
              kind: SpanKind.CONSUMER,
              attributes: {
                "messaging.system": "rabbitmq",
                "messaging.destination": queue,
                "messaging.operation": "receive",
              },
            },
            parentCtx,
          );

          await context.with(trace.setSpan(parentCtx, span), async () => {
            try {
              const content = msg.content.toString();
              const data = JSON.parse(content) as T;
              await onMessage(data, msg);
              channel.ack(msg);
              span.setStatus({ code: SpanStatusCode.OK });
            } catch (error) {
              span.setStatus({ code: SpanStatusCode.ERROR, message: String(error) });
              console.error(`[RabbitMQ] Error processing message from ${queue}:`, error);
              channel.nack(msg, false, false);
            } finally {
              span.end();
            }
          });
        }
      });
    });
  }

  async close() {
    try {
      await this.channelWrapper.close();
      await this.connection.close();
      console.log("RabbitMQ connection closed");
    } catch (error) {
      console.error("Error closing RabbitMQ connection:", error);
    }
  }
}

export const rabbitMQManager = new RabbitMQManager();
