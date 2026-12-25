# Working in this repo

Read `docs/architecture.md` first. Then the Blood skill: `skills/blood/SKILL.md` and its `references/` in the
Blood repo, plus `blood guide <topic>`. Blood is new: do not guess syntax, check it.
[docs/blood-notes.md](docs/blood-notes.md) lists compiler problems and ways around them; add what you find.

## Environment

    export PATH="$HOME/.blood/bin:$PATH"
    export BLOOD_CC="$HOME/.local/opt/llvm-21.1.8/bin/clang"
    export BLOOD_JOBS=3
    export BLOOD_CACHE_MAX_GB=20   # the default of 10 makes Blood delete packages that we still need

- Run every `blood check`, `test` and `build`, and every benchmark, through `scripts/heavy.sh`. It limits how many run
  at once across all clones and waits while memory is low: the machine has no swap, and running out kills other work.
- Look for syntax errors with `blood map FILE` first: it takes seconds, needs no slot, and saves a wait in the queue.
- `scripts/unit_tests.sh [PACKAGE...]` runs the unit tests of all packages, or of those named. Run it for all packages
  before a push that changes a signature: tests in other packages may stop compiling, and no build shows that.
- `blood test` on code that does not compile repeats the whole check for each refused test. Run one test first
  (`-k NAME`), then the suite. If a test run takes minutes without output, stop it and look for this.
- The machine is shared. Keep `BLOOD_JOBS=3`, prefix long builds with `nice -n 10`, and check `free -g` before
  anything that needs several GB. Never kill processes you did not start.
- Work in your own clone. Commit small, `git pull --rebase`, and push to `main` at least every 30 to 45 minutes.
  Never force-push.
- Never run `blood check` on `pkg/engine`, `pkg/slt` or `pkg/cli`: it costs more than 400 CPU seconds every time, even
  when nothing changed. `blood build slt.main --dev` in the same clone checks the same code, and after the first
  build it takes 5 to 20 CPU seconds for an edit inside function bodies. It costs minutes only after a change to a
  widely used type, or in a new clone.
- So work in one clone and keep its `.blood` directory. Do not make further clones to build in; if you must, copy
  `.blood` along, because a cold build costs about 450 CPU seconds.
- Before a push that touches `pkg/engine`, `pkg/exec`, `pkg/phys`, `pkg/slt` or `pkg/cli`, build `slt.main --dev` as
  above, on the state after your last rebase. `blood check` misses errors that only show in lowering or linking, such
  as `UseUninit`, and three broken states of `main` came from pushes without a build. After a change in `pkg/cli`,
  also build `cli_main.main --dev`: the test runner does not contain the shell. For other packages, `blood
  check` of the packages you changed is enough. A loop builds
  every new state of `main` and runs all test files. Its results are in `~/blood_sql_bin`: `bsql` and `slt` are the
  newest builds that worked, `run.tsv` the full results, `ci.log` one line per build and run. Look there after your
  push. If the build fails in your code, fixing it comes first.
- After a change in `pkg/exec` or `pkg/phys`, or in how `pkg/col` hashes, compares or copies keys, also run
  `bench/large.py --shell PATH` before the push, with an optimized shell; it takes about five minutes and has to end with
  0 different. The test files and the random queries use small tables, and an error that needs two of 100,000 keys to
  share 32 bits of their hash went through millions of them.
- Never put a dollar sign followed by an opening brace, as in Blood's string interpolation, into a shell command, not
  even in a quoted heredoc or a `sed` script. The safety check cannot read such a command with certainty and asks a
  person to approve it. Nobody sees the question, and you hang for good. Write such text with the Edit and Write
  tools. If a command is refused, never work around it: resend it in plain syntax only if it deletes nothing.
- For the same reason, do not mix `rm` with background groups in one command: two commands of that form hung.
  Mostly no deletion is needed: overwrite the file or use a new name. Start builds with `run_in_background`.
- Several agents share one scratchpad directory. Keep scratch files in a subdirectory named after your clone
  (`scratchpad/<clone>/`), never source a script from outside it, and use `git -C ~/blood_sql_wt/<clone>` with
  explicit paths in `git add`, so that a wrong working directory cannot commit someone else's work.
- Stay in the packages you were given. If you need a change elsewhere, make it small and say so in the commit.

## Speed of work

- Make slow commands finish sooner, without running fewer checks: split test suites into independent parts and
  run them at the same time in one tool call, each with its own output file. Do not overload the machine.
- A script that checks or measures something should finish in about a minute, unless a reliable answer needs longer.
- Before deleting anything you did not create, look at what it contains.

## Code

- Every public function has a short doc comment. Tests live in `*_tests.blood` beside the code.
- Files stay under about 1500 lines; split by topic.
- Port behaviour from DataFusion where the tests check it, and write it as Blood, not as translated Rust.
- No test-specific special cases in engine code.
- This repository is public: no private hostnames, internal links or credentials.
