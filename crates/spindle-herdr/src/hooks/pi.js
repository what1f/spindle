export default function (pi) {
  async function post(event) {
    try {
      await fetch(process.env.SPINDLE_HOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(event),
        signal: AbortSignal.timeout(2000),
      });
    } catch {
      // Callback delivery is optional.
    }
  }

  pi.on("session_start", (_event, ctx) => post({
    type: "session_bound",
    agent_kind: "pi",
    agent_session_id: ctx.sessionManager.getSessionId(),
    transcript_path: ctx.sessionManager.getSessionFile(),
  }));

  pi.on("tool_execution_end", (event) => post({
    type: "tool_call",
    tool_call_id: event.toolCallId,
    title: event.toolName,
    status: event.isError ? "failed" : "completed",
  }));

  pi.on("message_end", async ({ message }) => {
    if (message.role !== "assistant") return;
    const text = message.content.filter(part => part.type === "text").map(part => part.text).join("\n");
    if (text.trim()) await post({ type: "assistant_message", text });
  });
}
