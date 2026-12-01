// Jimu loads this file as a QuickJS module. Network access is host-dependent.
export default function spindle(jimu) {
    if (typeof fetch !== "function") return;

    async function post(event) {
        try {
            await fetch(HOOK_ENDPOINT, {
                method: "POST",
                signal: globalThis.AbortSignal?.timeout?.(2000),
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(event),
            });
        } catch {
            // Keep hook delivery independent of tool results and turn decisions.
        }
    }

    jimu.on("after_tool_call", ({ toolCall, isError }) => post({
        type: "tool_call",
        tool_call_id: toolCall.id,
        title: toolCall.name,
        status: isError ? "failed" : "completed",
    }));
    jimu.on("finish_turn", ({ message }) => {
        const text = message.content.filter(part => part.type === "text")
            .map(part => part.text).join("\n");
        if (text.trim()) return post({ type: "assistant_message", text });
    });
}
