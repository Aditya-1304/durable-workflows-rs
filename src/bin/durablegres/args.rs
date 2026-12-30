use std::collections::HashMap;

pub struct Command {
    pub name: &'static str,
    pub usage: &'static str,
    pub about: &'static str,
    pub needs: (usize, usize),
    pub options: &'static [(&'static str, &'static str, &'static str)],
    pub examples: &'static [&'static str],
}

pub const COMMANDS: [Command; 8] = [
    Command {
        name: "list",
        usage: "list [options]",
        about: "Show the newest workflows",
        needs: (0, 0),
        options: &[
            (
                "--status",
                "<status>",
                "Only this status, for example running or error",
            ),
            ("--name", "<workflow>", "Only workflows with this name"),
            ("--queue", "<queue>", "Only workflows in this queue"),
            ("--limit", "<n>", "Show at most n workflows (default 20)"),
            ("--waiting", "", "Same as --status waiting"),
            (
                "--by-version",
                "",
                "Count workflows per app version and status",
            ),
        ],
        examples: &["list", "list --status error --limit 5"],
    },
    Command {
        name: "show",
        usage: "show <id> [--watch]",
        about: "Show one workflow and its steps",
        needs: (1, 1),
        options: &[("--watch", "", "Keep updating until the workflow finishes")],
        examples: &["show last", "show 6249459b --watch"],
    },
    Command {
        name: "signal",
        usage: "signal <id> <topic> '<json>' [message-id]",
        about: "Send a message to a workflow",
        needs: (3, 4),
        options: &[],
        examples: &[
            "signal 6249459b approval '\"yes\"'",
            "signal 6249459b approval '{\"by\": \"sam\"}' message-1",
        ],
    },
    Command {
        name: "cancel",
        usage: "cancel <id>",
        about: "Stop a workflow that has not finished",
        needs: (1, 1),
        options: &[],
        examples: &["cancel 6249459b"],
    },
    Command {
        name: "resume",
        usage: "resume <id>",
        about: "Queue a CRASHED workflow again",
        needs: (1, 1),
        options: &[],
        examples: &["resume 6249459b"],
    },
    Command {
        name: "fork",
        usage: "fork <id> --from-step <n> [--app-version <version>]",
        about: "Copy a workflow and run it again from a step",
        needs: (1, 1),
        options: &[
            (
                "--from-step",
                "<n>",
                "First step to run again; earlier results are kept",
            ),
            (
                "--app-version",
                "<version>",
                "Run on workers of this version (default: same as the original)",
            ),
        ],
        examples: &["fork 6249459b --from-step 2"],
    },
    Command {
        name: "export",
        usage: "export <id>",
        about: "Print a workflow as a replay test fixture",
        needs: (1, 1),
        options: &[],
        examples: &["export 6249459b > tests/fixtures/order.json"],
    },
    Command {
        name: "help",
        usage: "help [command]",
        about: "Explain a command",
        needs: (0, 1),
        options: &[],
        examples: &["help list"],
    },
];

pub struct Args {
    pub command: &'static Command,
    pub json: bool,
    pub values: Vec<String>,
    options: HashMap<&'static str, String>,
}

impl Args {
    pub fn has(&self, option: &str) -> bool {
        self.options.contains_key(option)
    }

    pub fn option(&self, option: &str) -> Option<&str> {
        self.options.get(option).map(String::as_str)
    }
}

pub enum Request {
    Run(Args),
    Help(Option<&'static Command>),
    Version,
}

pub fn general_help() -> String {
    let mut text = String::from(
        "Inspect and control durablegres workflows\n\nUsage: durablegres <command> [--json]\n\nCommands:\n",
    );
    for command in &COMMANDS {
        text += &format!("  {:<8} {}\n", command.name, command.about);
    }
    text += "
Options:
  --json         Print JSON
  -h, --help     Print help, also for one command: durablegres show --help
  -V, --version  Print the version

An <id> can be the full id, its last 8 characters as printed by list, or for
show and export the word last, meaning the newest workflow.

DATABASE_URL selects the database. Default:
  postgres://postgres:pg@localhost:5432/postgres";
    text
}

pub fn command_help(command: &Command) -> String {
    let mut text = format!(
        "{}\n\nUsage: durablegres {}\n",
        command.about, command.usage
    );
    if !command.options.is_empty() {
        text += "\nOptions:\n";
    }
    for (name, value, about) in command.options {
        text += &format!("  {:<26} {about}\n", format!("{name} {value}"));
    }
    text += "\nExamples:";
    for example in command.examples {
        text += &format!("\n  durablegres {example}");
    }
    text
}

fn distance(a: &str, b: &str) -> usize {
    let mut row: Vec<usize> = (0..=b.chars().count()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, y) in b.chars().enumerate() {
            let replaced = diagonal + usize::from(x != y);
            diagonal = row[j + 1];
            row[j + 1] = replaced.min(row[j] + 1).min(diagonal + 1);
        }
    }
    row[b.chars().count()]
}

pub fn closest<'a>(word: &str, known: impl IntoIterator<Item = &'a str>) -> String {
    known
        .into_iter()
        .map(|candidate| (distance(word, candidate), candidate))
        .filter(|(distance, _)| *distance <= 2)
        .min()
        .map(|(_, candidate)| format!(", did you mean {candidate}?"))
        .unwrap_or_default()
}

fn find(name: &str) -> Result<&'static Command, String> {
    COMMANDS
        .iter()
        .find(|command| command.name == name)
        .ok_or_else(|| {
            let hint = closest(name, COMMANDS.iter().map(|command| command.name));
            format!("unknown command {name}{hint}\nSee durablegres --help")
        })
}

pub fn parse(words: Vec<String>) -> Result<Request, String> {
    let mut json = false;
    let mut help = false;
    let mut rest = Vec::new();
    for word in words {
        match word.as_str() {
            "--json" => json = true,
            "-h" | "--help" => help = true,
            _ => rest.push(word),
        }
    }
    let mut rest = rest.into_iter();
    let Some(name) = rest.next() else {
        return match help {
            true => Ok(Request::Help(None)),
            false => Err(general_help()),
        };
    };
    if name == "-V" || name == "--version" {
        return Ok(Request::Version);
    }
    let command = find(&name)?;
    if help {
        return Ok(Request::Help(Some(command)));
    }

    let usage = |problem: String| {
        format!(
            "{problem}\nUsage: durablegres {}\nExample: durablegres {}",
            command.usage, command.examples[0]
        )
    };
    let mut values = Vec::new();
    let mut options = HashMap::new();
    while let Some(word) = rest.next() {
        if !word.starts_with("--") {
            values.push(word);
            continue;
        }
        let (word, inline) = match word.split_once('=') {
            Some((word, value)) => (word.to_string(), Some(value.to_string())),
            None => (word, None),
        };
        let Some((option, value, _)) = command.options.iter().find(|(o, ..)| *o == word) else {
            let hint = closest(&word, command.options.iter().map(|(o, ..)| *o));
            return Err(usage(format!("unknown option {word}{hint}")));
        };
        let given = match (value.is_empty(), inline) {
            (true, None) => String::new(),
            (true, Some(_)) => return Err(usage(format!("{option} takes no value"))),
            (false, Some(given)) => given,
            (false, None) => rest
                .next()
                .ok_or_else(|| usage(format!("{option} needs a value")))?,
        };
        options.insert(*option, given);
    }

    let (least, most) = command.needs;
    if values.len() < least {
        return Err(usage(format!("{name} needs more arguments")));
    }
    if values.len() > most {
        return Err(usage(format!(
            "{name} got an unexpected argument: {}",
            values[most]
        )));
    }
    if command.name == "fork" && !options.contains_key("--from-step") {
        return Err(usage("fork needs --from-step".to_string()));
    }
    if command.name == "help" {
        let command = values.first().map(|name| find(name)).transpose()?;
        return Ok(Request::Help(command));
    }
    Ok(Request::Run(Args {
        command,
        json,
        values,
        options,
    }))
}
