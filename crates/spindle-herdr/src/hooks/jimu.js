export default function (jimu) {
  // Some QuickJS hosts provide no network API.
  if (typeof fetch !== "function") return;
  async function post(event) {
    try {
      await fetch(SPINDLE_ENDPOINT, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(event),
        signal: globalThis.AbortSignal?.timeout?.(2000),
      });
    } catch {
      // Callback delivery is optional.
    }
  }

  jimu.on("after_tool_call", ({ toolCall, isError }) => post({
    type: "tool_call",
    tool_call_id: toolCall.id,
    title: toolCall.name,
    status: isError ? "failed" : "completed",
  }));

  jimu.on("finish_turn", async ({ message }) => {
    const text = message.content.filter(part => part.type === "text").map(part => part.text).join("\n");
    if (text.trim()) await post({ type: "turn_completed", summary: text });
  });
}
