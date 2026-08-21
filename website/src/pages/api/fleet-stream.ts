import type { APIRoute } from 'astro';
import Redis from 'ioredis';

const redis = new Redis({
  host: process.env.REDIS_HOST || '127.0.0.1',
  password: process.env.REDIS_PASSWORD || 'secret_redis',
  db: 0,
});

export const GET: APIRoute = async ({ request }) => {
  const stream = new ReadableStream({
    start(controller) {
      const interval = setInterval(async () => {
        try {
          const states = await redis.hgetall('fleet:latest_states');
          
          // Parse the JSON strings, sort by latest timestamp to drop dead/old trucks, and limit to 100 entries
          const parsedStates = Object.values(states)
            .map((stateStr) => JSON.parse(stateStr))
            .sort((a, b) => b.timestamp - a.timestamp)
            .slice(0, 100);
          
          // SSE format requires data to be prefixed with 'data: ' and end with two newlines.
          // Stream chunks MUST be Uint8Array in modern fetch/response standards.
          const encoder = new TextEncoder();
          controller.enqueue(encoder.encode(`data: ${JSON.stringify(parsedStates)}\n\n`));
        } catch (err) {
          console.error('Redis fetch error in SSE stream:', err);
        }
      }, 1000); // 1000ms polling from Redis to push to client

      // Clean up the interval when the client disconnects
      request.signal.addEventListener("abort", () => {
        clearInterval(interval);
        try {
          controller.close();
        } catch (e) {
          // Ignore error if stream is already closed by the system
        }
      });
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
