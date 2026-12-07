// The rig's OpenAI completions endpoint. There is no upstream model or provider key.
import { appendFileSync, writeFileSync } from "node:fs";
import { clearInterval, setInterval } from "node:timers";

interface RequestMessage {
  role: string;
  content: string | { type: string; text?: string }[] | null;
}

const encoder = new TextEncoder();
const portFile = process.argv[2];
if (!portFile) throw new Error("the model requires a port file");
const requestsFile = process.argv[3];
if (!requestsFile) throw new Error("the model requires a request evidence file");
writeFileSync(requestsFile, "");

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  async fetch(request) {
    if (request.method !== "POST" || new URL(request.url).pathname !== "/v1/chat/completions") {
      return new Response(null, { status: 404 });
    }
    const input = (await request.json()) as {
      messages: RequestMessage[];
      model: string;
      stream?: boolean;
    };
    let index = input.messages.length - 1;
    let prompt = "";
    for (; index >= 0; index -= 1) {
      const message = input.messages[index];
      if (message?.role !== "user") continue;
      const content = message.content;
      const parts =
        typeof content === "string" ? [content] : (content ?? []).map((part) => part.text);
      // The plugin places the Dispatch reference history after the real user message. It is
      // not a prompt, even when the provider packs it with the user text in one message.
      prompt = parts.join("\n").split("[Dispatch:", 1)[0]?.trim() ?? "";
      if (prompt !== "") break;
    }
    // The request after the tool returns still contains the user's instruction. Answer it once.
    const usedTool =
      index >= 0 && input.messages.slice(index + 1).some((message) => message.role === "tool");
    const mode = usedTool
      ? "tool finished"
      : /\bsleep\b/i.test(prompt)
        ? "sleep"
        : /\bstream\b/i.test(prompt)
          ? "stream"
          : "text";
    const reply =
      mode === "tool finished" ? "The sleep tool finished." : "Reply from the stand-in model.";
    const common = {
      created: Math.floor(Date.now() / 1000),
      id: `chatcmpl-${crypto.randomUUID()}`,
      model: input.model,
    };
    // Keep the complete parsed POST, including fields outside the shape used above, before
    // sending any answer. RPC evidence truncates long lines and is not a model-request oracle.
    appendFileSync(requestsFile, `${JSON.stringify({ at: Date.now(), id: common.id, input })}\n`);
    const usage = { completion_tokens: 5, prompt_tokens: 10, total_tokens: 15 };
    console.log(`${new Date().toISOString()} ${common.id} ${mode}`);

    if (!input.stream) {
      return Response.json({
        ...common,
        choices: [
          { finish_reason: "stop", index: 0, message: { content: reply, role: "assistant" } },
        ],
        object: "chat.completion",
        usage,
      });
    }
    let tick: NodeJS.Timeout | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        const sse = (event: string) => controller.enqueue(encoder.encode(`data: ${event}\n\n`));
        const part = (delta: object, finish_reason: string | null = null) =>
          sse(
            JSON.stringify({
              ...common,
              choices: [{ delta, finish_reason, index: 0 }],
              object: "chat.completion.chunk",
            })
          );
        const finish = (reason: string) => {
          clearInterval(tick);
          part({}, reason);
          sse(JSON.stringify({ ...common, choices: [], object: "chat.completion.chunk", usage }));
          sse("[DONE]");
          controller.close();
        };
        part({ role: "assistant" });
        if (mode === "sleep") {
          part({
            tool_calls: [
              {
                function: { arguments: JSON.stringify({ command: "sleep 60" }), name: "bash" },
                id: `call_${crypto.randomUUID().replaceAll("-", "")}`,
                index: 0,
                type: "function",
              },
            ],
          });
          finish("tool_calls");
        } else if (mode === "stream") {
          part({ content: "Streaming from the stand-in model." });
          const until = performance.now() + 60_000;
          tick = setInterval(() => {
            if (performance.now() >= until) {
              part({ content: " Stream finished." });
              finish("stop");
            } else {
              part({ content: " ." });
            }
          }, 1_000);
        } else {
          part({ content: reply });
          finish("stop");
        }
      },
      cancel() {
        clearInterval(tick);
      },
    });
    return new Response(stream, { headers: { "Content-Type": "text/event-stream" } });
  },
});
writeFileSync(portFile, `${server.port}\n`);
