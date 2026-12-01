//! Standalone CLI entrypoint for independent workbench benchmarks (`workbench-bench`).
//!
//! Usage:
//!   workbench-bench list
//!   workbench-bench run <suite> [--input <readonly-path>] [--rows <N>] [--seed <S>]
//!   workbench-bench report <run-id|latest>

use binance_research_workbench_lib::bench_suite;
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

fn print_usage() {
    eprintln!(
        "Usage:
  workbench-bench list
  workbench-bench run <suite> [--input <readonly-path>] [--rows <N>] [--seed <S>]
  workbench-bench report <run-id|latest>"
    );
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        print_usage();
        return ExitCode::from(2);
    }

    match args[0].as_str() {
        "list" => {
            let suites = bench_suite::list_suites();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "benchmarks_root": bench_suite::benchmarks_root_dir().to_string_lossy(),
                    "suites": suites,
                }))
                .unwrap()
            );
            ExitCode::SUCCESS
        }
        "run" => {
            if args.len() < 2 {
                print_usage();
                return ExitCode::from(2);
            }
            let suite = &args[1];
            let mut input: Option<PathBuf> = None;
            let mut rows: Option<usize> = None;
            let mut seed: Option<u64> = None;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--input" if i + 1 < args.len() => {
                        input = Some(PathBuf::from(&args[i + 1]));
                        i += 2;
                    }
                    "--rows" if i + 1 < args.len() => {
                        rows = args[i + 1].parse::<usize>().ok();
                        i += 2;
                    }
                    "--seed" if i + 1 < args.len() => {
                        seed = args[i + 1].parse::<u64>().ok();
                        i += 2;
                    }
                    other => {
                        eprintln!("Unknown argument: {other}");
                        print_usage();
                        return ExitCode::from(2);
                    }
                }
            }
            match bench_suite::run_suite(suite, input.as_deref(), rows, seed) {
                Ok(report) => {
                    println!("{}", serde_json::to_string_pretty(&report).unwrap());
                    if report.semantic_verified && report.within_budget {
                        ExitCode::SUCCESS
                    } else if !report.semantic_verified {
                        eprintln!("FAILED: semantic verification failed!");
                        ExitCode::from(3)
                    } else {
                        eprintln!("WARN: performance budget exceeded (semantic checks passed)");
                        ExitCode::from(4)
                    }
                }
                Err(err) => {
                    eprintln!("ERROR: {err}");
                    ExitCode::from(1)
                }
            }
        }
        "report" => {
            let run_id = args.get(1).map(|s| s.as_str()).unwrap_or("latest");
            match bench_suite::load_report(run_id) {
                Ok(rep) => {
                    println!("{}", serde_json::to_string_pretty(&rep).unwrap());
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("ERROR: {err}");
                    ExitCode::from(1)
                }
            }
        }
        _ => {
            print_usage();
            ExitCode::from(2)
        }
    }
}
