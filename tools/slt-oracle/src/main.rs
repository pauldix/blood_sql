//! Prints what the `sqllogictest` crate makes of test files, in the format of the Blood runner's
//! own dump commands, so that the two can be compared with `diff`:
//!
//!   parse FILE...    every record, as `slt --dump-records`
//!   run FILE...      every record's verdict with the scripted engine, as `slt --dump-verdicts`
//!   floats SEED N    N floats formatted as cells, as `slt --dump-floats`
//!   regex FILE       PATTERN<TAB>TEXT lines matched, as `slt --dump-regex`
//!
//! `validate`, `normalize` and `expand_row` are copied from DataFusion's
//! `datafusion/sqllogictest/src` (Apache License 2.0).

use bigdecimal::BigDecimal;
use sqllogictest::*;
use std::str::FromStr;

#[derive(Debug, PartialEq, Eq, Clone)]
struct Col(char);

impl ColumnType for Col {
    fn from_char(c: char) -> Option<Self> {
        Some(Col(if "BDIPRT".contains(c) { c } else { '?' }))
    }
    fn to_char(&self) -> char {
        self.0
    }
}

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\t', "\\t").replace('\n', "\\n").replace('\r', "\\r")
}

fn normalize(s: &String) -> String {
    s.trim_end().to_string()
}

fn validate(normalizer: Normalizer, actual: &[Vec<String>], expected: &[String]) -> bool {
    const IGNORE_MARKER: &str = "<slt:ignore>";
    let contains_ignore_marker = expected.iter().any(|line| line.contains(IGNORE_MARKER));
    let normalized_expected = expected.iter().map(normalizer).collect::<Vec<_>>();
    let normalized_actual =
        actual.iter().map(|strs| strs.join(" ")).map(|s| s.trim_end().to_string()).collect::<Vec<_>>();
    if contains_ignore_marker {
        let expected_snapshot = normalized_expected.join("\n");
        let actual_snapshot = normalized_actual.join("\n");
        let fragments: Vec<&str> = expected_snapshot.split(IGNORE_MARKER).collect();
        let mut pos = 0;
        for (i, frag) in fragments.iter().enumerate() {
            if frag.is_empty() {
                continue;
            }
            if let Some(idx) = actual_snapshot[pos..].find(frag) {
                if (i == 0) && (idx != 0) {
                    return false;
                }
                pos += idx + frag.len();
            } else {
                return false;
            }
        }
        return true;
    }
    normalized_actual == normalized_expected
}

fn expand_row(mut row: Vec<String>) -> Vec<Vec<String>> {
    let Some(cell) = row.pop() else { return vec![row] };
    let lines: Vec<_> = cell.split('\n').collect();
    if lines.len() < 2 {
        row.push(cell);
        return vec![row];
    }
    let mut out = vec![row];
    for (idx, l) in lines.into_iter().enumerate() {
        let content = l.trim_start();
        let new_prefix = "-".repeat(l.len() - content.len());
        let line_num = idx + 1;
        out.push(vec![format!("{line_num:02}){new_prefix}{content}")]);
    }
    out
}

#[derive(Debug)]
struct Failure(String);
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DataFusion error: {}", self.0)
    }
}
impl std::error::Error for Failure {}

/// The scripted engine of `pkg/slt/scripted.blood`.
#[derive(Default)]
struct Scripted {
    calls: u64,
}

impl DB for Scripted {
    type Error = Failure;
    type ColumnType = Col;
    fn engine_name(&self) -> &str {
        "DataFusion"
    }
    fn run(&mut self, sql: &str) -> Result<DBOutput<Col>, Failure> {
        self.calls += 1;
        let mut lines = sql.lines().peekable();
        if lines.peek() == Some(&"explain") {
            lines.next();
        }
        let Some(first) = lines.next() else { return Err(Failure("SQL error: nothing to play".into())) };
        let words: Vec<&str> = first.split_whitespace().collect();
        let one = |t: &str, v: String| {
            Ok(DBOutput::Rows { types: vec![Col(t.chars().next().unwrap())], rows: vec![vec![v]] })
        };
        match words.first().copied().unwrap_or("") {
            "done" => Ok(DBOutput::StatementComplete(0)),
            "answer" => {
                let types: Vec<Col> = words.get(1).unwrap_or(&"").chars().map(Col).collect();
                let rows: Vec<Vec<String>> = lines
                    .map(|l| l.split('|').map(|c| c.replace("\\n", "\n")).collect())
                    .flat_map(expand_row)
                    .collect();
                if rows.is_empty() && types.is_empty() {
                    return Ok(DBOutput::StatementComplete(0));
                }
                Ok(DBOutput::Rows { types, rows })
            }
            "fail" => {
                let mut text = first[5.min(first.len())..].to_string();
                for l in lines {
                    text.push('\n');
                    text.push_str(l);
                }
                Err(Failure(text))
            }
            "calls" => one("I", self.calls.to_string()),
            "flaky" => {
                if self.calls < words[1].parse().unwrap() {
                    return Err(Failure(format!("Execution error: call {}", self.calls)));
                }
                one("I", words[2].to_string())
            }
            verb => Err(Failure(format!("SQL error: ParserError(\"Expected: a verb, found: {verb}\")"))),
        }
    }
}

fn error_text(e: &ExpectedError) -> String {
    match e {
        ExpectedError::Empty => "any".into(),
        ExpectedError::Inline(r) => format!("pattern {}", esc(r.as_str())),
        ExpectedError::Multiline(s) => format!("exact {}", esc(s)),
        ExpectedError::SqlState(s) => format!("sqlstate {s}"),
    }
}

fn conditions_text(c: &[Condition]) -> String {
    c.iter()
        .map(|c| match c {
            Condition::OnlyIf { label } => format!("onlyif:{label}"),
            Condition::SkipIf { label } => format!("skipif:{label}"),
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn place(l: &Location) -> String {
    l.to_string().replace("\nat ", " < ")
}

fn dump(r: &Record<Col>) -> Option<String> {
    Some(match r {
        Record::Statement { loc, conditions, sql, expected, retry, .. } => {
            let e = match expected {
                StatementExpect::Ok => "ok".to_string(),
                StatementExpect::Count(n) => format!("count {n}"),
                StatementExpect::Error(e) => format!("error {}", error_text(e)),
            };
            let n = retry.as_ref().map(|r| r.attempts).unwrap_or(0);
            format!("statement\t{}\t{}\t{}\t{n}\t{}", place(loc), conditions_text(conditions), e, esc(sql))
        }
        Record::Query { loc, conditions, sql, expected, retry, .. } => {
            let e = match expected {
                QueryExpect::Error(e) => format!("error {}", error_text(e)),
                QueryExpect::Results { types, sort_mode, label, results, .. } => format!(
                    "rows {} {} {} {}",
                    types.iter().map(|c| c.to_char()).collect::<String>(),
                    match sort_mode {
                        None => "-",
                        Some(SortMode::NoSort) => "nosort",
                        Some(SortMode::RowSort) => "rowsort",
                        Some(SortMode::ValueSort) => "valuesort",
                    },
                    label.as_deref().unwrap_or(""),
                    esc(&results.join("\n"))
                ),
            };
            let n = retry.as_ref().map(|r| r.attempts).unwrap_or(0);
            format!("query\t{}\t{}\t{}\t{n}\t{}", place(loc), conditions_text(conditions), e, esc(sql))
        }
        Record::System { loc, conditions, command, stdout, retry, .. } => format!(
            "system\t{}\t{}\t{}\t{}\t{}",
            place(loc),
            conditions_text(conditions),
            esc(stdout.as_deref().unwrap_or("<none>")),
            retry.as_ref().map(|r| r.attempts).unwrap_or(0),
            esc(command)
        ),
        Record::Let { loc, conditions, variables, sql, .. } => {
            format!("let\t{}\t{}\t{}\t0\t{}", place(loc), conditions_text(conditions), variables.join(","), esc(sql))
        }
        Record::Halt { .. } => "halt".into(),
        Record::Sleep { duration, .. } => format!("sleep {}", duration.as_nanos()),
        Record::HashThreshold { threshold, .. } => format!("hash-threshold {threshold}"),
        Record::Control(Control::SortMode(m)) => format!("sortmode {m:?}"),
        Record::Control(Control::ResultMode(m)) => format!("resultmode {m:?}"),
        Record::Control(Control::Substitution(b)) => format!("substitution {b}"),
        _ => return None,
    })
}

fn verdicts(path: &str) {
    let records = match parse_file::<Col>(path) {
        Ok(r) => r,
        Err(_) => {
            println!("{path}\tparse error");
            return;
        }
    };
    let mut runner = Runner::new(|| async { Ok(Scripted::default()) });
    runner.add_label("Datafusion");
    runner.with_column_validator(strict_column_validator);
    runner.with_normalizer(normalize);
    runner.with_validator(validate);
    let mut halted = false;
    for r in records {
        if let Record::Halt { .. } = r {
            halted = true;
        }
        let loc = match &r {
            Record::Statement { loc, .. }
            | Record::Query { loc, .. }
            | Record::System { loc, .. }
            | Record::Let { loc, .. } => Some(place(loc)),
            _ => None,
        };
        if halted {
            if let Some(l) = loc {
                println!("{l}\tskipped");
            }
            continue;
        }
        let out = futures::executor::block_on(runner.run_async(r));
        if let Some(l) = loc {
            let verdict = match out {
                Ok(RecordOutput::Nothing) => "skipped",
                Ok(_) => "pass",
                Err(_) => "fail",
            };
            println!("{l}\t{verdict}");
        }
    }
}

fn cell(text: &str, special: Option<&str>, places: i64) -> String {
    if let Some(s) = special {
        return s.to_string();
    }
    BigDecimal::from_str(text).unwrap().round(places).normalized().to_plain_string()
}

fn special(nan: bool, inf: bool, neg: bool) -> Option<&'static str> {
    if nan {
        Some("NaN")
    } else if inf {
        Some(if neg { "-Infinity" } else { "Infinity" })
    } else {
        None
    }
}

/// The sequence `slt --dump-floats` uses: splitmix64.
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E3779B97F4A7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
    z ^ (z >> 31)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args[0].as_str() {
        "parse" => {
            for p in &args[1..] {
                match parse_file::<Col>(p) {
                    Ok(records) => records.iter().filter_map(dump).for_each(|l| println!("{l}")),
                    Err(_) => println!("{p}\tparse error"),
                }
            }
        }
        "run" => args[1..].iter().for_each(|p| verdicts(p)),
        "floats" => {
            let mut state: u64 = args[1].parse().unwrap();
            for i in 0..args[2].parse::<u64>().unwrap() {
                let bits = next(&mut state);
                // Every other number is of everyday size, where rounding matters.
                let x = if i % 2 == 0 { f64::from_bits(bits) } else { (bits >> 20) as i64 as f64 / 1e13 - 0.5 };
                let y = if i % 2 == 0 { f32::from_bits(bits as u32) } else { x as f32 };
                let sx = special(x.is_nan(), x.is_infinite(), x < 0.0);
                let sy = special(y.is_nan(), y.is_infinite(), y < 0.0);
                println!(
                    "{} {} {}",
                    cell(&x.to_string(), sx, 12),
                    cell(&x.to_string(), sx, 15),
                    cell(&y.to_string(), sy, 12)
                );
            }
        }
        "regex" => {
            let text = std::fs::read_to_string(&args[1]).unwrap();
            let lines: Vec<&str> = text.lines().collect();
            for p in &lines {
                match regex::Regex::new(p) {
                    Err(_) => println!("refused"),
                    Ok(re) => {
                        let hits: String = lines
                            .iter()
                            .map(|t| if re.is_match(&t.replace('\\', "")) { '1' } else { '0' })
                            .collect();
                        println!("{hits}");
                    }
                }
            }
        }
        other => panic!("unknown command {other}"),
    }
}
