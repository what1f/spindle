/// Normalize Markdown for Feishu CardKit 2.0 `markdown` components:
/// - Protect fenced code blocks from inline transformations.
/// - Fix CommonMark/Feishu bold delimiter failures around CJK punctuation (e.g. `**最佳设计：**网关`).
/// - Downgrade H1–H3 headings (H1 -> H4, H2–H6 -> H5) so card headings stay proportional.
/// - Add breathing room around tables and fenced code blocks.
/// - Strip non-`img_` Markdown images to avoid CardKit 200570 validation errors.
pub(crate) fn normalize_markdown(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }

    let chunks = split_fenced_blocks(text);
    let has_large_heading = chunks
        .iter()
        .any(|chunk| !chunk.is_code && has_h1_to_h3(&chunk.text));

    let mut out = String::with_capacity(text.len() + 32);
    for (idx, chunk) in chunks.iter().enumerate() {
        if chunk.is_code {
            if !out.is_empty() && !out.ends_with("\n<br>\n") {
                if !out.ends_with('\n') {
                    out.push('\n');
                }
                out.push_str("<br>\n");
            }
            out.push_str(&chunk.text);
            if idx + 1 < chunks.len() {
                if !out.ends_with('\n') {
                    out.push('\n');
                }
                out.push_str("<br>\n");
            }
        } else {
            let mut part = strip_invalid_images(&chunk.text);
            part = fix_cjk_bold(&part);
            if has_large_heading {
                part = downgrade_headings(&part);
            }
            part = space_tables_and_headings(&part);
            out.push_str(&part);
        }
    }

    collapse_blank_lines(&out)
}

/// Escape inline Markdown punctuation for tool titles inside `lark_md`.
pub(crate) fn escape_lark_md(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(
            ch,
            '\\' | '`' | '*' | '_' | '{' | '}' | '[' | ']' | '<' | '>'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Wrap text in a safe fenced code block whose fence length exceeds any backtick run inside.
pub(crate) fn fenced_code(content: &str, lang: &str) -> String {
    let normalized = content.replace("\r\n", "\n");
    let trimmed = normalized.trim();
    let longest = trimmed.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(3.max(longest + 1));
    format!("{fence}{lang}\n{trimmed}\n{fence}")
}

struct Chunk {
    is_code: bool,
    text: String,
}

fn split_fenced_blocks(text: &str) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut fence: Option<(char, usize)> = None;

    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_start();
        if let Some((fc, flen)) = fence {
            current.push_str(line);
            let run = trimmed.chars().take_while(|&c| c == fc).count();
            if run >= flen && trimmed[run * fc.len_utf8()..].trim().is_empty() {
                chunks.push(Chunk {
                    is_code: true,
                    text: std::mem::take(&mut current),
                });
                fence = None;
            }
        } else if let Some((fc, flen)) = detect_fence_open(trimmed) {
            if !current.is_empty() {
                chunks.push(Chunk {
                    is_code: false,
                    text: std::mem::take(&mut current),
                });
            }
            current.push_str(line);
            fence = Some((fc, flen));
        } else {
            current.push_str(line);
        }
    }

    if !current.is_empty() {
        chunks.push(Chunk {
            is_code: fence.is_some(),
            text: current,
        });
    }
    chunks
}

fn detect_fence_open(trimmed: &str) -> Option<(char, usize)> {
    let first = trimmed.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let run = trimmed.chars().take_while(|&c| c == first).count();
    if run < 3 {
        return None;
    }
    let rest = &trimmed[run * first.len_utf8()..];
    if first == '`' && rest.contains('`') {
        return None;
    }
    Some((first, run))
}

fn has_h1_to_h3(text: &str) -> bool {
    text.lines()
        .any(|line| line.starts_with("# ") || line.starts_with("## ") || line.starts_with("### "))
}

fn downgrade_headings(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 16);
    for line in text.split_inclusive('\n') {
        let hashes = line.bytes().take_while(|&b| b == b'#').count();
        if (1..=6).contains(&hashes) && line.as_bytes().get(hashes) == Some(&b' ') {
            let target = if hashes == 1 { "####" } else { "#####" };
            out.push_str(target);
            out.push_str(&line[hashes..]);
        } else {
            out.push_str(line);
        }
    }
    out
}

fn space_tables_and_headings(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return text.to_owned();
    }
    let trailing_newline = text.ends_with('\n');
    let mut out: Vec<String> = Vec::with_capacity(lines.len() + 8);
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if is_table_line(line) {
            if let Some(prev) = out.last()
                && !prev.trim().is_empty()
                && prev.trim() != "<br>"
            {
                out.push(String::new());
            }
            if !out.is_empty() && out.last().map(String::as_str) != Some("<br>") {
                out.push("<br>".into());
                out.push(String::new());
            }
            while i < lines.len() && is_table_line(lines[i]) {
                out.push(lines[i].to_owned());
                i += 1;
            }
            if let Some(next) = lines.get(i) {
                let next_trimmed = next.trim();
                if !next_trimmed.is_empty()
                    && !next_trimmed.starts_with("---")
                    && !next_trimmed.starts_with("#### ")
                    && !next_trimmed.starts_with("##### ")
                {
                    out.push(String::new());
                    out.push("<br>".into());
                }
            }
            continue;
        }

        out.push(line.to_owned());
        if is_downgraded_heading(line)
            && let Some(next) = lines.get(i + 1)
            && is_downgraded_heading(next)
        {
            out.push("<br>".into());
        }
        i += 1;
    }

    let mut joined = out.join("\n");
    if trailing_newline {
        joined.push('\n');
    }
    joined
}

fn is_table_line(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.len() >= 2 && trimmed.starts_with('|') && trimmed.ends_with('|')
}

fn is_downgraded_heading(line: &str) -> bool {
    line.starts_with("#### ") || line.starts_with("##### ")
}

fn is_punctuation(ch: char) -> bool {
    ch.is_ascii_punctuation()
        || matches!(
            ch,
            '：' | '，'
                | '。'
                | '！'
                | '？'
                | '；'
                | '、'
                | '（'
                | '）'
                | '【'
                | '】'
                | '《'
                | '》'
                | '「'
                | '」'
                | '『'
                | '』'
                | '“'
                | '”'
                | '‘'
                | '’'
                | '—'
                | '…'
        )
}

/// Insert a space around `**...**` when punctuation meets a CJK/word character,
/// ensuring CommonMark parsers (including Feishu CardKit) recognize the bold span.
fn fix_cjk_bold(text: &str) -> String {
    if !text.contains("**") {
        return text.to_owned();
    }
    let chars: Vec<char> = text.chars().collect();
    let len = chars.len();
    let mut out = String::with_capacity(text.len() + 8);
    let mut i = 0;
    let mut in_inline_code = false;

    while i < len {
        if chars[i] == '`' {
            in_inline_code = !in_inline_code;
            out.push('`');
            i += 1;
            continue;
        }
        if !in_inline_code && i + 1 < len && chars[i] == '*' && chars[i + 1] == '*' {
            // Find matching closing `**` on the same line, outside inline code.
            let mut j = i + 2;
            let mut inner_code = false;
            let mut close = None;
            while j + 1 < len && chars[j] != '\n' {
                if chars[j] == '`' {
                    inner_code = !inner_code;
                    j += 1;
                    continue;
                }
                if !inner_code && chars[j] == '*' && chars[j + 1] == '*' {
                    if j > i + 2 {
                        close = Some(j);
                    }
                    break;
                }
                j += 1;
            }
            if let Some(end) = close {
                let first_inner = chars[i + 2];
                let last_inner = chars[end - 1];
                let prev = i.checked_sub(1).map(|k| chars[k]);
                let next = chars.get(end + 2).copied();

                if let Some(p) = prev
                    && !p.is_whitespace()
                    && !is_punctuation(p)
                    && is_punctuation(first_inner)
                    && !out.ends_with(' ')
                {
                    out.push(' ');
                }
                for &ch in &chars[i..end + 2] {
                    out.push(ch);
                }
                if let Some(n) = next
                    && !n.is_whitespace()
                    && !is_punctuation(n)
                    && is_punctuation(last_inner)
                {
                    out.push(' ');
                }
                i = end + 2;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// Remove `![alt](src)` unless `src` is a Feishu `img_*` key.
fn strip_invalid_images(text: &str) -> String {
    if !text.contains("![") {
        return text.to_owned();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'!'
            && bytes.get(i + 1) == Some(&b'[')
            && let Some(alt_end) = text[i + 2..].find("](")
        {
            let src_start = i + 2 + alt_end + 2;
            if let Some(src_end) = text[src_start..].find(')') {
                let src = text[src_start..src_start + src_end].trim();
                if src.starts_with("img_") {
                    out.push_str(&text[i..src_start + src_end + 1]);
                }
                i = src_start + src_end + 1;
                continue;
            }
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn collapse_blank_lines(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut newlines = 0;
    for ch in text.chars() {
        if ch == '\n' {
            newlines += 1;
            if newlines <= 2 {
                out.push('\n');
            }
        } else {
            newlines = 0;
            out.push(ch);
        }
    }
    out
}
