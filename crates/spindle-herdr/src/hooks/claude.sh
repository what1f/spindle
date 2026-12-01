#!/bin/sh
# Post only fields that belong in a Spindle event. Ignore callback failures.
payload=$(jq -ce '
  if .hook_event_name == "SessionStart" then
    {type:"session_bound", agent_kind:"claude", agent_session_id:.session_id, transcript_path}
  elif .hook_event_name == "PostToolUse" then
    {type:"tool_call", tool_call_id:.tool_use_id, title:.tool_name, status:"completed"}
  elif .hook_event_name == "Stop" then
    {type:"turn_completed", summary:.last_assistant_message}
  elif .hook_event_name == "Notification" then
    {type:"approval_needed", title:(.title // ""), summary:(.message // "")}
  else empty end
' 2>/dev/null) || exit 0
printf '%s' "$payload" | curl -fsS -m 2 -X POST -H 'Content-Type: application/json' \
  --data-binary @- -- "$SPINDLE_HOOK_URL" >/dev/null 2>&1
exit 0
