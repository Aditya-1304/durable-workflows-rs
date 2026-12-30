use std::io::IsTerminal;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::data::{Details, Listed, Step};

const SHORT: usize = 60;
const TIME: &str = "%Y-%m-%d %H:%M:%S UTC";

pub fn short_id(id: Uuid) -> String {
    id.to_string()[28..].to_string()
}

fn paint(text: &str, code: &str) -> String {
    match std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none() {
        true => format!("\x1b[{code}m{text}\x1b[0m"),
        false => text.to_string(),
    }
}

fn dim(text: &str) -> String {
    paint(text, "2")
}

pub fn bold(text: &str) -> String {
    paint(text, "1")
}

pub fn status(status: &str, wait_reason: Option<&str>) -> &'static str {
    match (status, wait_reason) {
        ("ENQUEUED", Some(_)) => "WAITING",
        ("ENQUEUED", None) => "ENQUEUED",
        ("RUNNING", _) => "RUNNING",
        ("SUCCESS", _) => "SUCCESS",
        ("ERROR", _) => "ERROR",
        ("CRASHED", _) => "CRASHED",
        ("CANCELLED", _) => "CANCELLED",
        _ => "NONDETERMINISTIC",
    }
}

fn paint_status(status: &str, width: usize) -> String {
    let code = match status {
        "SUCCESS" => "32",
        "RUNNING" => "36",
        "WAITING" | "ENQUEUED" => "33",
        "CANCELLED" => "2",
        _ => "31",
    };
    paint(&format!("{status:<width$}"), code)
}

fn duration(time: TimeDelta) -> String {
    let millis = time.num_milliseconds().max(0);
    let seconds = millis / 1000;
    match seconds {
        0 => format!("{millis}ms"),
        1..60 => format!("{:.1}s", millis as f64 / 1000.0),
        60..3600 => format!("{}m {}s", seconds / 60, seconds % 60),
        3600..86_400 => format!("{}h {}m", seconds / 3600, seconds % 3600 / 60),
        _ => format!("{}d {}h", seconds / 86_400, seconds % 86_400 / 3600),
    }
}

fn age(time: DateTime<Utc>) -> String {
    let seconds = (Utc::now() - time).num_seconds().max(0);
    match seconds {
        0..60 => format!("{seconds}s ago"),
        60..3600 => format!("{}m ago", seconds / 60),
        3600..86_400 => format!("{}h ago", seconds / 3600),
        _ => format!("{}d ago", seconds / 86_400),
    }
}

fn shorten(text: &str, most: usize) -> String {
    let line = text.replace(['\n', '\r'], " ");
    if line.chars().count() <= most {
        return line;
    }
    let start: String = line.chars().take(most - 3).collect();
    format!("{start}...")
}

fn until(time: DateTime<Utc>) -> String {
    let left = time - Utc::now();
    if left > TimeDelta::days(20 * 365) {
        return "no time limit".to_string();
    }
    if left <= TimeDelta::zero() {
        return "due now".to_string();
    }
    format!("{} left", duration(left))
}

fn topic(text: &str) -> String {
    match text.strip_prefix("__child_done:") {
        Some(child) => format!("child {}", child.get(28..).unwrap_or(child)),
        None => format!("signal {text}"),
    }
}

fn waiting(reason: &str, not_before: Option<DateTime<Utc>>) -> String {
    let left = not_before.map(until).unwrap_or_default();
    match reason.strip_prefix("recv:") {
        Some(name) => format!("for {}, {left}", topic(name)),
        None => format!("sleeping, {left}"),
    }
}

fn detail(row: &Listed) -> String {
    if row.worker_lost {
        return paint("worker lost, will be retried", "33");
    }
    match (&row.wait_reason, &row.error) {
        (Some(reason), _) if row.status == "ENQUEUED" => waiting(reason, row.not_before),
        (_, Some(error)) => shorten(error, SHORT),
        _ => String::new(),
    }
}

pub fn list(rows: &[Listed], total: i64) -> Vec<String> {
    if rows.is_empty() {
        return vec!["no workflows found".to_string()];
    }
    let widest = |cells: Vec<usize>, least: usize| cells.into_iter().max().unwrap_or(0).max(least);
    let name = widest(rows.iter().map(|r| r.name.chars().count()).collect(), 8);
    let state = widest(
        rows.iter()
            .map(|r| status(&r.status, r.wait_reason.as_deref()).len())
            .collect(),
        8,
    );
    let mut lines = vec![dim(&format!(
        "{:<8}  {:<name$}  {:<state$}  {:<8}  DETAILS",
        "ID", "WORKFLOW", "STATUS", "CREATED"
    ))];
    for row in rows {
        let shown = status(&row.status, row.wait_reason.as_deref());
        let line = format!(
            "{}  {:<name$}  {}  {:<8}  {}",
            short_id(row.id),
            row.name,
            paint_status(shown, state),
            age(row.created_at),
            detail(row)
        );
        lines.push(line.trim_end().to_string());
    }
    if total > rows.len() as i64 {
        lines.push(dim(&format!(
            "\nshowing {} of {total}, use --limit or --status to see others",
            rows.len()
        )));
    }
    lines
}

fn step_name(step: &Step) -> String {
    let name = step.name.strip_prefix("durable::").unwrap_or(&step.name);
    match step.kind.as_str() {
        "recv_deadline" => format!("wait for {}", topic(name.trim_start_matches("recv:"))),
        "recv" => format!("got {}", topic(name.trim_start_matches("recv:"))),
        "child" => format!("start child {}", name.trim_start_matches("child:")),
        "event" => format!("set event {}", name.trim_start_matches("set_event:")),
        "compensate" => format!("undo {}", name.trim_start_matches("compensate:")),
        _ => name.to_string(),
    }
}

fn step_result(step: &Step) -> String {
    if let Some(error) = &step.error {
        return paint(&shorten(error, SHORT), "31");
    }
    let Some(output) = &step.output else {
        return String::new();
    };
    let time = || output.as_str()?.parse::<DateTime<Utc>>().ok();
    match step.kind.as_str() {
        "sleep" | "recv_deadline" => match time() {
            Some(time) if time - step.completed_at > TimeDelta::days(20 * 365) => {
                "no time limit".to_string()
            }
            Some(time) => format!("until {}", time.format(TIME)),
            None => shorten(&output.to_string(), SHORT),
        },
        "child" => match output.as_str().and_then(|id| id.parse().ok()) {
            Some(id) => short_id(id),
            None => shorten(&output.to_string(), SHORT),
        },
        "recv" if output.is_null() => "timed out".to_string(),
        _ if output.is_null() => String::new(),
        _ => shorten(&output.to_string(), SHORT),
    }
}

fn next(details: &Details) -> Option<String> {
    let w = &details.workflow;
    let id = short_id(w.id);
    match status(&w.status, w.wait_reason.as_deref()) {
        "WAITING" => {
            let topic = w.wait_reason.as_deref()?.strip_prefix("recv:")?;
            (!topic.starts_with("__child_done:"))
                .then(|| format!("durablegres signal {id} {topic} '<json>'"))
        }
        "CRASHED" => Some(format!("durablegres resume {id}")),
        "ERROR"
            if details
                .steps
                .iter()
                .all(|step| !matches!(step.kind.as_str(), "compensate" | "child")) =>
        {
            let failed = details.steps.iter().find(|step| step.error.is_some())?;
            Some(format!(
                "durablegres fork {id} --from-step {}",
                failed.step_id
            ))
        }
        _ => None,
    }
}

pub fn show(details: &Details) -> Vec<String> {
    let w = &details.workflow;
    let shown = status(&w.status, w.wait_reason.as_deref());
    let mut lines = vec![
        format!("{}  {}", bold(&w.name), paint_status(shown, 0)),
        String::new(),
    ];
    let mut field = |name: &str, value: String| {
        lines.push(format!("{}{value}", dim(&format!("{name:<10}"))));
    };

    field("id", w.id.to_string());
    field("queue", w.queue_name.clone());
    field("version", w.app_version.clone());
    if let Some(parent) = w.parent_id {
        field("parent", short_id(parent));
    }
    field(
        "created",
        format!("{} ({})", w.created_at.format(TIME), age(w.created_at)),
    );
    if w.finished() {
        field("took", duration(w.updated_at - w.created_at));
    }
    if w.crashes > 0 {
        field(
            "crashes",
            format!(
                "{} (stops after {} in a row)",
                w.crashes,
                i64::from(w.max_recoveries) + 1
            ),
        );
    }
    if w.worker_lost {
        field("worker", paint("lost, waiting for another worker", "33"));
    }
    if shown == "WAITING"
        && let Some(reason) = &w.wait_reason
    {
        field("waiting", waiting(reason, w.not_before));
    }
    if w.input != Value::Null {
        field("input", shorten(&w.input.to_string(), SHORT));
    }
    if let Some(output) = w.output.as_ref().filter(|output| !output.is_null()) {
        field("output", shorten(&output.to_string(), SHORT));
    }
    if let Some(error) = &w.error {
        field("error", paint(error, "31"));
    }

    if !details.steps.is_empty() {
        let names: Vec<_> = details.steps.iter().map(step_name).collect();
        let width = names
            .iter()
            .map(|n| n.chars().count())
            .max()
            .unwrap_or(0)
            .max(4);
        lines.push(String::new());
        lines.push(dim(&format!(
            "{:>4}    {:<width$}  {:>8}  RESULT",
            "#", "STEP", "AT"
        )));
        for (step, name) in details.steps.iter().zip(names) {
            let is_last = details
                .steps
                .last()
                .is_some_and(|s| s.step_id == step.step_id);
            let mark = match &step.error {
                Some(_) => paint("✗", "31"),
                None if is_last && shown == "WAITING" => paint("…", "33"),
                None => paint("✓", "32"),
            };
            let at = format!("+{}", duration(step.completed_at - w.created_at));
            let attempts = match step.attempts {
                1 => String::new(),
                n => dim(&format!(" ({n} attempts)")),
            };
            let line = format!(
                "{:>4}  {mark} {name:<width$}  {at:>8}  {}{attempts}",
                step.step_id,
                step_result(step)
            );
            lines.push(line.trim_end().to_string());
        }
    }

    if !details.children.is_empty() {
        lines.push(String::new());
        lines.push(dim("CHILDREN"));
    }
    for child in &details.children {
        lines.push(format!(
            "  {}  {}  {}",
            short_id(child.id),
            paint_status(status(&child.status, child.wait_reason.as_deref()), 9),
            child.name
        ));
    }
    if let Some(next) = next(details) {
        lines.push(String::new());
        lines.push(format!("{}{next}", dim("next: ")));
    }
    lines
}
