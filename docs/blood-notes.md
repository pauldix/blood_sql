# Notes on Blood 0.0.21

Problems we hit, and what works instead. Add yours: one line for the symptom, one for the way out.
Say so if you did not find the cause.

## Compiler problems

- `blood test` checks everything again for each refused test (8 to 20 s each for `exec`), so one lowering error can
  make a run of 30 s take 10 minutes. After an error run a single test: `blood test FILE -k NAME`.
- `blood check` does not report lowering errors. Code that no test or program reaches can still fail to compile,
  so cover it with a test.
- Generic code is only checked where it is used, so test each type that matters.
- `Vec.push` refuses an enum or struct that has both owned and borrowed fields (`BIR ownership rule BorrowedReturn`).
  A `Vec` literal or comprehension works. Better: one type that owns and one that borrows, as `col.Datum` and `col.Arg`.
- A `match` arm cannot return a borrow of the payload of such a mixed enum (`view_escapes`).
  Take the parameter as `view T` and declare `from { param }`.
- `b.view()` of a `Box` bound in a pattern cannot be returned. Return the box: `Option<view Box<Field>>`.
- The payload of an enum cannot be changed in place. Use a struct of buffers (`col.Builder`), or take the value out and
  put it back.
- `for e in es { if e.kind is .A(x) { .. continue } f(e) }` fails with `UseUninit` at `f(e)`: the pattern takes the
  field out of `e`. Put the test into a function that borrows `e`. `let (a, _) = f()` fails in the same way; keep the
  tuple and read `t.0`. `blood build --all-errors` shows only the first of these errors.
- `let (a, b) = (x.view(), y.view())` can fail with `UseUninit`. Call a helper function with two parameters.
- An `@inline` function may call its closure parameter at one place only. Merge the branches first.
  Nor may it pass the closure on to another function (`block_expand`).
- An `@overflow(wrap)` function that takes a closure cannot expand into a caller with another overflow mode
  (`block_expand`). Leave the attribute off the outer function and put it on a helper that has the arithmetic.
- A `mut` argument of a function that takes a closure must be a variable or a field, not an expression.
- A borrow of a temporary cannot be passed to a generic inline function (`view_escapes`). Bind it with `let` first.
- `for x in f(..)` over a temporary fails with `LenderKilled` when the loop body changes something else. Bind the
  result with a typed `let` first.
- `for part in xs[..].split(",")` fails with `view_escapes`. Bind the slice first.
- `if xs[1].value is .Str(s) { return f(s) }` can fail with `view_escapes`, also when `f` returns an owned value. Let a
  helper return the text as an owned `str` first.
- A list of views keeps its elements borrowed until its last use: `[x.name.clone() for x in views]` in the struct
  literal that also takes a slice of `views` fails with `live_view`. Collect the owned values before the borrow.
- An `if` as an index (`xs[if a { 1 } else { 0 }]`) has literals without a type. Bind it to a typed `let` first.
- A `move` parameter does not take a field of a call's result (`f(make().expr)`). Write `f(make().expr.clone())`.
- A layer with state needs a typed `let` and a plain call that is not generic, or `layer_step` is unsupported.
- A closure cannot get a mutable slice of its caller's local (`cannot_mutate_immutable_borrow`). Let it return the value.

- A closure inside a closure cannot use what the outer one captured (`xs.any { x => x.parts().any { y => f(y, reg) } }`
  gives "unsupported closure"). Write a named function with loops.
- A closure that calls the function it is written in (recursion through `visit { .. }`) passes `blood check` and is
  refused by the build with `unsupported link: bad_callback`. Recurse through a second named function instead.

## Language surprises

- There is no `panic`. Use `assert "message" == ""` in tests, `fail` in library code.
- `bool` has no `&` or `|`. For code without branches compute both sides first, then use `&&` and `||`.
- `_ = f()` is not allowed; write `let _ = f()`.
- `is` does not work on tuples. Use `match`.
- `try f() catch { .. }` needs the `?`: `try { f()? } catch { e => .. }`, or `f() catch { e => .. }` for one call.
- `let` with a struct pattern, or `is` on a field, can move the field. A helper that borrows the struct avoids it.
- `boxed.view().clone()` clones the reference. `boxed.clone()` clones the value.
- Closures have no parentheses around their parameters: `{ x, y => x + y }`.
- A literal passed to a generic function needs its suffix: `Vec.filled(n, 0u32)`.
- A mutable subslice exists only as an argument: `f(mut out[a..b])`.
- A comprehension gives a `Vec`. For a `[T]` parameter bind it to a `Vec` first.
- Generic code that writes into a `[T]` needs `T: std.Copy + std.Storable`, and `Vec.filled(n, zero.clone())`.
- There is no `char` type. Use `std.text.Char`, `std.text.chars(s)` and `std.text.push_char(mut s, c)`.
- "UseUninit" at a later line of a function that has a trailing closure in the middle of an `&&` chain: move the
  closure's work into a function.
- A closure cannot be stored in a local. In a condition, a trailing closure needs parentheses: `if xs.any({ x => .. })`.
- `?` works on an `Option` in a function that returns an `Option`. `x ?? default` also handles failures.
- `Vec.swap_remove`, `remove`, `insert`, `replace` and `pop` can fail with `NotFound`. Add `??` where they cannot.
- `.to_owned()` turns a view into an owned value; for `str` and slices use `.clone()`.
- A method on a `priv struct` is "no method" in other files. Leave out `priv`.
- Looping over a field while calling a `mut` method on its owner is refused (`LenderKilled`). Clone the list, or loop over
  indexes.
- `Precision<u64>.add` is not a legal name for a function. Write `Precision.add` and give the type in the parameters.
- A pattern in a tuple `let` cannot have a type. `[u64]` has no `contains`, `Vec` has it.
- `if k is .List(inner)` binds a copy, so changing it does not change `k`.
  A binding in a pattern cannot be `mut`: write `let r = r` below it.
- `for a in args` lends `a` from the loop variable, so views of `a` cannot be kept in a list. Index `args[i]` instead.
- `\$` is not an escape. A dollar sign in a string is `$$`, which matters in patterns like `"^a$$"`.
  A dollar sign right before an interpolation takes three: `"$$$n"` gives `$1` when `n` is 1, while two give the text `$n`.
- `x.to_u64()`, `x.to_u8()` and the like wrap and extend the sign. There is no `wrapping_to_u64`.
- An enum variant with several values needs names for them: `.Uniform { n: 2, types: [..] }`.
- `priv fn Type.name` cannot be called from other files of the package. Leave out `priv`, or use a free function.
- An operation of a service can give a function value, but `.Some(f)` written in the layer is refused ("a closure is
  second-class"). Get it from an ordinary function there. Its result counts as borrowed from the arguments; `from {}`
  on the operation in the service says that it is not. In the layer `from` is not allowed.
- `vec[i].fetch_add(..)` on a vector of `Atomic` is refused ("not_copyable"), and so is a view of the element
  ("invalid_bir"). Put the `Atomic` into a struct of its own, bind a view of that, and call a function on it.
- `if x is .Some(mut v)` does not exist: a pattern binds a copy. Keep the value in a `let` and change that.
- In a `catch` of several error types, a type alone is no pattern ("a bare `expr.SqlError` is no variant"). Name a
  variant, or bind the rest: `e => ..`. An array literal has no `contains` either, unless it is bound to a `Vec`.
- A package that is fetched with Git may do nothing unless each `Dep` on the way to it has `caps`, and the program's own
  manifest has a `Grant` for each package behind the first. Builds in this workspace do not notice when `caps` are
  missing. So a `Dep` on `engine`, `exec` or `parquet_io` here always has them.
- The main thread has a stack of 8 MB, or whatever `ulimit -s` says. On Linux `std.os.raise_stack_limit` lets it grow
  further from then on: `provide { std.os.Libc } { let _ = std.os.raise_stack_limit(bytes) }` in `main`.
- The threads of the task pool have 8 MB too, and nothing public chooses another size, nor starts a thread with one.
  Recursion over data of any depth needs a limit; see [limits.md](limits.md).
- All arms of a `match` share one stack frame, which has room for the variables of every arm. In a function that calls
  itself, put rare or large arms, and everything after the call to itself, into other functions: 12 KB became 1 KB.
- Another recursive variant in a type that is already part of a cycle, such as the syntax tree's `Expr`, can make
  checking and lowering a package take 20 minutes instead of 4. Use the variants that are there. Cause not found.
- An `extern service` can be provided only in `main` or a test ("which the enclosing definition does not hold"). Other
  functions that call it say `needs`.

## Library

- `std.u64.div_rem_wide` is a loop over bits when the divisor has more than 32. `col` has its own (`i128.blood`).
- There is no unchecked way from `[u8]` to `str`. Work on `[u8]` where speed matters.
- `std.text.push_f64_shortest` and `push_f32_shortest` change to exponents at other sizes than Rust's `ryu`.
  Use `col.push_f64`, `col.push_f32` and `col.push_f16`, which match arrow-rs.
- The `regex` package has its own error texts and size limits. `func.compile_regex` gives those of Rust's crate.
  `Matcher.find_bytes_at` gives the longest match, not the one that Rust prefers. `Matcher.captures_at` gives that one,
  with its groups, and is several times as fast as `regex.captures_bytes` with a `Pike`, but it takes a `str`.
  Convert the text of all rows once and pass slices of it: a slice of a `str` is a borrow, a converted row is a copy.
- `blood test` shortens long values of a failed `assert ==`. Print them with `dbg` and run with `--show-output`.
- There is no bzip2 (`text_io` has a decoder), and `std.compress.zstd` has one compression level.
- When two shortest float texts are equally near, Blood takes the even digit and Rust the larger one.
- `std.sys.argv_command` sends the output of the child to nowhere unless told otherwise.
- `std.text` parses `-NaN` without its sign.
- `mul_wide` exists for `u64` only. For signed values multiply the sizes and put the sign back.
- Shifts of an `i64` take an `i64` count, those of a `u64` a `u64` count.
- A test must not have the name of a function of its package (`duplicate_definition`).
- `blood bench` compiles everything the package needs with `-O3`: over 9 minutes for `func`. To tune one loop, copy it
  with `col` and `cal` into a small workspace, which takes 10 seconds.

## Speed

- For loops that vectorize, make the output with `Vec.filled(n, zero)`, take `v.slice_mut(0, n)`, cut the inputs to the
  same length (`xs[0..n]`) and index all of them with one counter. Put `@overflow(wrap)` on the function.
- Do not `match` on an enum inside a loop over rows.
- Calling `std.bytes.find` on all remaining rows after each match took at least 4 times as long as searching the next
  row by itself first.
  Fastest is one search over the bytes of the whole column (`find_all` in `func`), with 64 bytes at a time against
  the first and the last byte of the text.
- Division is slow, and a multiplication for the upper 64 bits does not vectorize. `func.Divisor` divides a column by a
  constant through `f64`, which is exact for sizes below 2^49, and several times as fast.
- `col.load_short` is slow for the last 16 bytes of a buffer. Load a constant once, not per row.
- Lengths of short text are unpredictable, so branches on them are slow. `col.load_short` and `col.same_bytes` have none.

**A prefetch function in `std` is missing.**
A loop that looks keys up in a table larger than the cache waits for each slot, unless it asks for it some rows earlier.
Measured in a small program with 4 million rows, 16 bytes a slot and tables half full or less, in nanoseconds per row:

| Groups | One row after the other | Slots of 128 rows copied first | Prefetched, 128 rows at a time |
|---:|---:|---:|---:|
| 10,000 | 5.0 | 4.9 | 5.4 |
| 100,000 | 8.2 | 8.4 | 7.5 |
| 300,000 | 11.8 | 13.8 | 9.6 |
| 1,000,000 | 20.1 | 19.0 | 17.4 |

The instruction can be reached today: an `extern service` whose C symbol is `"llvm.prefetch.p0"`, with the arguments
`(@ptr at: [T], write: i32, keep: i32, data: i32)` and constants for the last three, compiles to a bare `prfm` without a call.
But only the entry of a program or a test may `provide` such a service (`service_wiring`: a package cannot be given `.Unsafe`).
A library would have to pass it through the `needs` of every function from there down to the loop, hundreds of them here.
What is needed is a function like `std.mem.prefetch(xs: [T], i: u64)`, for reading and for writing, without a service and
without a trap if `i` is out of range, since it changes nothing that a program can see.

## Slow type checking: values from recursive type cycles

If `blood check` takes more than a few seconds of CPU for a package, look for this first
(`blood check --self-profile` shows the time under `check`).

For most ownership questions about a type, the compiler walks every simple path through a cycle of types that
refer to each other, and repeats that for each function that moves, pushes or destructures such a value.
Borrowing is cheap. Measured CPU seconds for one function that pushes the value onto a `Vec`, with the first
version of our syntax tree: `Expr` 0.07, `Query` 0.7, `Update` 6.1, `CreateFunction` 68.

- Take such values by view, and clone the leaves you need. Avoid `match move` on the big types of a cycle.
- Move them in few places: small helper functions that wrap, take or replace a node, used everywhere.
- Avoid edges from small types back to big ones. One edge from a query back to all statements tied every DDL type
  into the cycle. Hold rarely used parts as text, or as an index into a list, instead.

Taking a value apart by view is not free either: each `x is .Variant(y)` walks the type once. Measured seconds per
test: `Statement` 8, `SetExpr` 0.43, `PipeOperator` 0.38, `TableFactor` 0.17, `JoinOperator` 0.16, `Expr` under 0.01.

The cause of that is in the compiler (0.0.21, `pat_peel_has_linear` and `call_type_blocker`): it remembers a type as
done only if the walk met no cycle in it. A type that contains itself, such as `Expr`, is never done, so it is walked
again at every place that mentions it. A test on an `Expr` itself is cheap, because `Expr` is then being walked already.
In a package of 18 small types, each mentioning the one before it twice, one test takes 6.3 seconds and doubles with
each further type. Without the one type that contains itself it takes 0.6.

- No wrapper hides a type from these walks: they go through `Box`, `Vec` and `Option`. An id into a list does.
  Measured per test with every `Query` in the tree held by id: `SetExpr` 0.49 to 0.09, `TableFactor` 0.20 to 0.04.
  We have not done that, because every user of the tree would need the list as well.
- Test such a value once: a `match` costs less than two tests, however many arms it has: 15 seconds for `Statement`.
  In a `match`, unlike with
  `is`, patterns joined by `|` can bind a name.
- Handle the error of a function that returns such a value with `catch`, not with `match try`, and ask the first word of
  a statement what it is, not the finished `Statement`. That, and fewer uses of one `Vec<Statement>`, brought a cold
  check of the whole parser from 156 to 104 seconds, with changes in two functions.
  Fewer calls of functions that return a `Statement` (four less in one `match`) saved nothing.
- Do not return views of such values in a struct. Two functions that did, and called each other, took 30 seconds.
  Return a position in the list, or do the work where the view is. A plain `Option<view T>` is fine.

`blood check` of a package also checks the functions of other packages that it reaches, tests included.
A test in `pkg/plan` that called the parser made its check three times as long (245 seconds, 85 without), so those
tests are in `pkg/engine`, which reaches the parser anyway.
For the same reason `blood check pkg.function` can take long: it checks everything that the function calls.
To find the slow functions, copy the package, replace all bodies but one by a call of
`fn stub<T>() -> T { stub<T>() }`, and time `blood check pkg.function` on that.

The types of `pkg/phys` are cheap, measured with probe functions that push a value or take it apart: at most about
0.1 CPU seconds per function for `PhysExpr`, `PhysNode` and `PhysicalPlan`. The whole package takes about
37 with 1,224 definitions, measured while other builds kept the machine busy.
Their cycles are short: a plan holds plans, an expression holds expressions, and no expression holds a plan.
Keep it so: no `PhysicalPlan` inside an expression, `Aggregate`, `Statistics` or `Properties`. Use an id or an input.

`blood test PACKAGE` runs the tests of all packages that reach it (`scope=reaching`), which for `pkg/sqlparse` did not end
within 25 minutes. Name the files to run only its own: `blood test pkg/sqlparse/parse_tests.blood`.

`blood check` on an unchanged package costs the same again (`0 hit` in the profile), so check once per batch of edits.
