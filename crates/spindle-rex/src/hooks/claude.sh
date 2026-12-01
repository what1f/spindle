#!/bin/sh
# Send only the fields used by Spindle. Leave tool arguments and results private.
jq -ce '
    if .hook_event_name == "SessionStart" then
        {type:"session_bound", agent_kind:"claude", agent_session_id:.session_id, transcript_path}
    elif .hook_event_name == "PostToolUse" then
        {type:"tool_call", tool_call_id:.tool_use_id, title:.tool_name, status:"completed"}
    elif .hook_event_name == "Stop" then
        {type:"turn_completed", summary:.last_assistant_message}
    elif .hook_event_name == "Notification" and .notification_type == "permission_prompt" then
        {type:"approval_needed", title:(.title // ""), summary:(.message // "")}
    else empty end
' 2>/dev/null | {
    IFS= read -r event || exit 0
    printf '%s' "$event" | curl -fsS -m 2 -X POST "$SPINDLE_HOOK_URL" \
        -H 'Content-Type: application/json' --data-binary @- >/dev/null 2>&1
}
exit 0
