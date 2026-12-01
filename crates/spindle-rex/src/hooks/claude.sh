#!/bin/sh
input=$(cat)
event=$(printf '%s' "$input" | jq -r '.hook_event_name // empty' 2>/dev/null) || exit 0

interact() {
    curl -fsS -m 600 -X POST -H 'Content-Type: application/json' \
        --data-binary @- -- "$SPINDLE_HOOK_INTERACT_URL" 2>/dev/null
}

case "$event" in
PermissionRequest)
    payload=$(printf '%s' "$input" | jq -ce '
        select(.tool_name != "AskUserQuestion") |
        {type:"approval", title:.tool_name, summary:(.tool_input.description // .tool_input.command // .tool_name),
         details:(.tool_input | tostring)}
    ') || exit 0
    reply=$(printf '%s' "$payload" | interact) || exit 0
    [ -n "$reply" ] || exit 0
    printf '%s' "$reply" | jq -c '
        .decision |
        if .cancelled != true and ((.option_id // "") | startswith("allow"))
        then {behavior:"allow"} else {behavior:"deny", message:"Rejected in IM"} end |
        {hookSpecificOutput:{hookEventName:"PermissionRequest", decision:.}}
    '
    ;;
PreToolUse)
    questions=$(printf '%s' "$input" | jq -ce '
        select(.tool_name == "AskUserQuestion") | .tool_input.questions[]
    ') || exit 0
    # Collect JSON strings so multiline answers survive and a later failure emits no partial result.
    answers=$(while IFS= read -r question; do
        payload=$(printf '%s' "$question" | jq -ce '{
            type:"ask_user", title:(.header // "Question"), prompt:.question,
            options:[(.options // [])[] | {id:.label, label:.label, description:.description}],
            multi_select:(.multiSelect // false), allow_free_text:true
        }') || exit 1
        reply=$(printf '%s' "$payload" | interact) || exit 1
        [ -n "$reply" ] || exit 1
        printf '%s' "$reply" | jq -ce --argjson q "$question" '
            .answer | select(type == "object") |
            (if .cancelled then "Cancelled"
             else [(.selected_option_ids // [])[], (.free_text | select(. != null and . != ""))] | join(", ")
             end) | "\($q.question): \(.)"
        ' || exit 1
    done <<EOF
$questions
EOF
    ) || exit 0
    printf '%s' "$answers" | jq -sc '
        {hookSpecificOutput:{hookEventName:"PreToolUse", permissionDecision:"deny",
         permissionDecisionReason:("User answered in IM:\n" + join("\n"))}}
    '
    ;;
SessionStart|PostToolUse|Stop|Notification)
    # PermissionRequest handles approval whenever the interaction endpoint is configured.
    if [ "$event" = Notification ] && [ -n "$SPINDLE_HOOK_INTERACT_URL" ]; then exit 0; fi
    payload=$(printf '%s' "$input" | jq -ce '
        if .hook_event_name == "SessionStart" then
            {type:"session_bound", agent_kind:"claude", agent_session_id:.session_id, transcript_path}
        elif .hook_event_name == "PostToolUse" then
            {type:"tool_call", tool_call_id:.tool_use_id, title:.tool_name, status:"completed"}
        elif .hook_event_name == "Stop" then
            {type:"turn_completed", summary:.last_assistant_message}
        elif .notification_type == "permission_prompt" then
            {type:"approval_needed", title:(.title // ""), summary:(.message // "")}
        else empty end
    ') || exit 0
    printf '%s' "$payload" | curl -fsS -m 2 -X POST -H 'Content-Type: application/json' \
        --data-binary @- -- "$SPINDLE_HOOK_URL" >/dev/null 2>&1
    ;;
esac
exit 0
