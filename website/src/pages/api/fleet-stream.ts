import type { APIRoute } from 'astro';
import Redis from 'ioredis';

const redisAddress = import.meta.env.REDIS_HOST || '127.0.0.1:6379';
const [redisHost, redisPort] = redisAddress.split(':');
const redis = new Redis({
  host: redisHost,
  port: Number(redisPort) || 6379,
  password: import.meta.env.REDIS_PASSWORD || 'secret_redis',
  db: 0,
});

export const prerender = false;

export const GET: APIRoute = async ({ request }) => {
  const stream = new ReadableStream({
    async start(controller) {
      const subscriber = redis.duplicate();
      const encoder = new TextEncoder();
      const states = new Map<string, Record<string, unknown>>();
      let closed = false;

      subscriber.on('error', (err) => {
        console.error('Redis subscriber error in SSE stream:', err);
      });

      const sendStates = () => {
        if (closed) return;

        const latestStates = Array.from(states.values())
          .sort((a, b) => Number(b.timestamp) - Number(a.timestamp))
          .slice(0, 100);

        controller.enqueue(encoder.encode(`data: ${JSON.stringify(latestStates)}\n\n`));
      };

      const close = async () => {
        if (closed) return;
        closed = true;
        await subscriber.unsubscribe('fleet:telemetry_events').catch(() => undefined);
        await subscriber.quit().catch(() => undefined);
        try {
          controller.close();
        } catch {
          // Ignore errors if the stream is already closed.
        }
      };

      request.signal.addEventListener('abort', close, { once: true });

      try {
        const initialStates = await redis.hgetall('fleet:latest_states');
        for (const stateString of Object.values(initialStates)) {
          const state = JSON.parse(stateString) as Record<string, unknown>;
          states.set(String(state.device_id), state);
        }
        sendStates();

        subscriber.on('message', (_channel, message) => {
          try {
            const state = JSON.parse(message) as Record<string, unknown>;
            states.set(String(state.device_id), state);
            sendStates();
          } catch (err) {
            console.error('Invalid telemetry event in Redis Pub/Sub:', err);
          }
        });
        await subscriber.subscribe('fleet:telemetry_events');
      } catch (err) {
        console.error('Redis Pub/Sub error in SSE stream:', err);
        await close();
      }
    }
  });

  return new Response(stream, {
    headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
    }
  });
};
