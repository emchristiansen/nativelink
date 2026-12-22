// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Turn the worker's "Action finished" journal records into a TOML settings table.

use core::cmp::Reverse;
use std::collections::HashMap;
use std::io::{self, BufRead, Write};

use jiff::Timestamp;

const TWO_GIB_KB: u64 = 2 * 1024 * 1024;

struct Samples {
    first: Timestamp,
    last: Timestamp,
    peaks: Vec<u64>,
}

// Tracing surrounds individual field names and values with ANSI SGR sequences.
fn strip_color(line: &str) -> String {
    let mut plain = String::with_capacity(line.len());
    let mut parts = line.split("\x1b[");
    plain.push_str(parts.next().unwrap_or_default());
    for part in parts {
        if let Some((_, text)) = part.split_once('m') {
            plain.push_str(text);
        }
    }
    plain
}

fn record(line: &str) -> Option<(Timestamp, String, u64)> {
    let (prefix, fields) = line.split_once("Action finished, ")?;
    let time = prefix.split_whitespace().next()?.parse().ok()?;
    let (_, peak) = fields.split_once("peak_memory_kb: ")?;
    let peak = peak.split(',').next()?.parse().ok()?;
    if fields.contains(", sampled: false") {
        return None;
    }
    // Decode just the quoted string, even if it contains commas or escaped quotes.
    let (_, value) = fields.split_once(", target: ")?;
    let target = serde_json::Deserializer::from_str(value)
        .into_iter::<String>()
        .next()?
        .ok()?;
    Some((time, target, peak))
}

fn generate(input: impl BufRead, mut output: impl Write) -> io::Result<()> {
    let mut targets = HashMap::new();
    for line in input.lines() {
        let line = line?;
        if !line.contains("Action finished") {
            continue;
        }
        let Some((time, target, peak)) = record(&strip_color(&line)) else {
            continue;
        };
        let samples = targets.entry(target).or_insert_with(|| Samples {
            first: time,
            last: time,
            peaks: Vec::new(),
        });
        samples.first = samples.first.min(time);
        samples.last = samples.last.max(time);
        samples.peaks.push(peak);
    }

    let mut rows = Vec::new();
    for (target, mut samples) in targets {
        let max = samples.peaks.iter().copied().max().unwrap_or_default();
        if max > TWO_GIB_KB {
            // The max selects the target. All its samples contribute to the rank.
            samples.peaks.sort_unstable();
            let count = samples.peaks.len();
            let p95 = samples.peaks[(95 * count).div_ceil(100) - 1];
            rows.push((
                Reverse(p95),
                target,
                count,
                max,
                samples.first,
                samples.last,
            ));
        }
    }
    rows.sort_unstable();
    writeln!(output, "[reservations_by_target_kb]")?;
    for (Reverse(p95), target, count, max, first, last) in rows {
        let key = serde_json::to_string(&target)?;
        writeln!(
            output,
            "{key} = {p95}  # records={count} max_kb={max} window={first}..{last}"
        )?;
    }
    Ok(())
}

fn main() -> io::Result<()> {
    generate(io::stdin().lock(), io::stdout().lock())
}

#[cfg(test)]
mod tests {
    use core::fmt::Write as _;

    use super::*;

    fn table(input: &str) -> String {
        let mut output = Vec::new();
        generate(input.as_bytes(), &mut output).unwrap();
        String::from_utf8(output).unwrap()
    }

    #[test]
    fn nearest_rank_includes_peaks_below_the_cutoff() {
        let mut input = String::new();
        for i in (1..=21).rev() {
            let peak = if i == 21 { TWO_GIB_KB + 1 } else { i };
            let kind = if i == 21 { "RustCompile" } else { "Test" };
            writeln!(input,
                "2026-12-22T00:00:{i:02}Z Action finished, kind: {kind}, peak_memory_kb: {peak}, target: \"pkg:bin\""
            ).unwrap();
        }
        let output = table(&input);
        assert!(output.contains("\"pkg:bin\" = 20  # records=21 max_kb=2097153"));
        assert!(output.contains("window=2026-12-22T00:00:01Z..2026-12-22T00:00:21Z"));
    }

    #[test]
    fn ignores_unmeasured_actions_and_missing_fields() {
        let output = table(
            "2026-12-22T00:00:00Z Action finished, peak_memory_kb: 0, sampled: false, target: \"pkg:bin\"\n\
             2026-12-22T00:00:00Z Action finished, peak_memory_kb: 3145728, sampled: true\n\
             2026-12-22T00:00:00Z Action finished, kind: Test, target: \"pkg:bin\"\n\
             2026-12-22T00:00:00Z Action finished, peak_memory_kb: 3145728, target: \"pkg:bin\"\n",
        );
        assert_eq!(output.lines().count(), 2);
        assert!(output.contains("\"pkg:bin\" = 3145728  # records=1 "));
    }

    #[test]
    fn only_peaks_strictly_above_two_gib_qualify() {
        let output = table(
            "2026-12-22T00:00:00Z Action finished, peak_memory_kb: 2097152, target: \"pkg:equal\"\n\
             2026-12-22T00:00:00Z Action finished, peak_memory_kb: 2097153, target: \"pkg:above\"\n",
        );
        assert!(!output.contains("pkg:equal"));
        assert!(output.contains("\"pkg:above\" = 2097153"));
    }

    #[test]
    fn colored_records_round_trip_as_toml() {
        let output = table(
            "  \x1b[2m2026-12-22T00:00:00Z\x1b[0m INFO nativelink_worker::action_usage: \
             \x1b[32mAction finished, \x1b[1;32mpeak_memory_kb\x1b[0m: 3145728, sampled: true, \
             \x1b[1;32mtarget\x1b[0m\x1b[32m: \"pkg:a.b,\\\"c\", input_files: 1\x1b[0m\n",
        );
        let parsed: toml::Table = toml::from_str(&output).unwrap();
        assert_eq!(
            parsed["reservations_by_target_kb"]["pkg:a.b,\"c"].as_integer(),
            Some(3145728)
        );
    }
}
