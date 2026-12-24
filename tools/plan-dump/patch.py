#!/usr/bin/env python3
"""Changes a copy of DataFusion so that its optimizer writes plans: patch.py DATAFUSION

With PLAN_DUMP=FILE, the optimizer's unit tests write what they give to `Optimizer::optimize` or to a rule's
`rewrite`. With RULE_DUMP=FILE, every program that uses DataFusion writes the plans before and after each rule.
"""
import pathlib
import shutil
import sys

root = pathlib.Path(sys.argv[1])
crate = root / "datafusion/optimizer"
shutil.copy(pathlib.Path(__file__).with_name("dump.rs"), crate / "src/dump.rs")


def change(name, *pairs, tests=True):
    """Replace in the file, or only in its test module."""
    path = crate / "src" / name
    text = path.read_text()
    at = text.index("mod tests {") if tests else 0
    head, tail = text[:at], text[at:]
    for old, new in pairs:
        assert old in tail, f"{name}: {old!r} not found"
        tail = tail.replace(old, new) if tests else tail.replace(old, new, 1)
    path.write_text(head + tail)


lib = crate / "src/lib.rs"
lib.write_text(lib.read_text() + "\nmod dump;\n")
change("optimizer.rs", ("    pub fn optimize<F>(", """    pub fn optimize<F>(
        &self, plan: LogicalPlan, config: &dyn OptimizerConfig, observer: F,
    ) -> Result<LogicalPlan>
    where
        F: FnMut(&LogicalPlan, &dyn OptimizerRule),
    {
        #[cfg(test)]
        let input = crate::dump::before(&plan, config);
        let r = self.optimize_inner(plan, config, observer);
        #[cfg(test)]
        crate::dump::optimized(
            &self.rules.iter().map(|r| r.name()).collect::<Vec<_>>().join(","),
            config.options().optimizer.max_passes, &input, &r,
        );
        r
    }

    fn optimize_inner<F>("""), ("                let result = match rule.apply_order() {",
      "                let dumped = crate::dump::before_rule(&new_plan, config);\n"
      "                let result = match rule.apply_order() {"),
     ("                        new_plan = data;\n",
      "                        new_plan = data;\n"
      "                        crate::dump::after_rule(rule.name(), dumped, &new_plan);\n"), tests=False)
for name, rule in [("eliminate_duplicated_expr.rs", "EliminateDuplicatedExpr"),
                   ("rewrite_set_comparison.rs", "RewriteSetComparison"),
                   ("eliminate_join.rs", "EliminateJoin"),
                   ("replace_filter_top1.rs", "ReplaceFilterTop1")]:
    change(name, (f"{rule}::new().rewrite(plan, ", f"crate::dump::rewrite(&{rule}::new(), plan, "))
for name in ["extract_equijoin_predicate.rs", "eliminate_cross_join.rs"]:
    change(name, ("rule.rewrite(", "crate::dump::rewrite(&rule, "))

alias = root / "datafusion/common/src/alias.rs"
text = alias.read_text()
alias.write_text(text.replace("    /// Return a unique alias with", """    /// The next id.
    pub fn peek(&self) -> usize { self.next_id.load(Ordering::Relaxed) }

    /// Return a unique alias with""", 1))
