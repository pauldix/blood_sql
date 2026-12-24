# Adding functions

Planning and evaluation are separate, and joined by numbers.

- A **definition** (`expr.ScalarDef`, `AggregateDef`, `WindowDef`, `TableFnDef`, `HigherOrderDef` in
  `pkg/expr/func.blood`) says everything the planner needs: name, aliases, signature, volatility, result
  field, rewrites, documentation.
- `expr.Registry` holds the definitions. An expression refers to one by `FuncRef { id, name }`, where `id`
  is its position in the registry's list for that sort of function.
- A definition carries `family` and `code`. `func.eval_scalar(def, args)` calls the family's `eval_*`
  function, which does a `match` on `code`.

Definitions are data with optional hooks, which are plain function pointers. Blood has no trait objects,
and a function pointer's result counts as a borrow of its arguments, so evaluation must not go through one.

## Families

One family is one owner. Family `math` is `pkg/func/math.blood`, plus `pkg/func/math_*.blood` when that gets
long, with tests in `math_*_tests.blood`. The stubs exist and are already wired up in
`pkg/func/registry.blood`, so adding functions only touches the family's own files.
The family numbers are in `pkg/expr/families.blood`.

All files of the package share the namespace `func`: start private helpers with the family's name.

## A scalar function

```blood
const MATH_ABS: u32 = 0

pub fn register_math(mut r: expr.Registry) {
    r.add_scalar(expr.ScalarDef {
        name: "abs"
        signature: expr.Signature.numeric(1, .Immutable)
        family: expr.FAMILY_MATH
        code: MATH_ABS
        return_type: .Some(math_same_type)
        doc: .Some(expr.Documentation {
            section: "Math Functions"
            description: "Returns the absolute value of a number."
            syntax: "abs(numeric_expression)"
        })
    })
}

fn math_same_type(args: [col.DataType]) -> Result<col.DataType, expr.SqlError> { .Ok(args[0].clone()) }

pub fn eval_math(code: u32, a: EvalArgs) -> col.Datum fails { expr.SqlError } {
    match code {
        MATH_ABS => math_abs(a)?
        _ => { fail expr.SqlError.Internal("no function $code in family math") }
    }
}
```

Rules:

- `name` is DataFusion's `name()`; other names go in `aliases`. Both are lower case. Plans print `name`.
- Copy the signature from DataFusion's definition: it decides both the coercion and the error text.
  `UserDefined` needs `coerce_types`. The signature types are in `pkg/expr/signature.blood`.
- Give `return_type`, or `return_field` if DataFusion overrides `return_field_from_args`.
  They see types after coercion. The planner reports a missing hook as an internal error.
  `ReturnArgs.time_zone` is the session's time zone. It comes from `Registry.time_zone`, which the
  session must set whenever `datafusion.execution.time_zone` changes.
- Hooks return `Result`. Inside one, `?` works on results and options; call a function that `fails` with
  `(try f())?`. Their arguments are borrowed, so clone what goes into the result.
- `simplify` returns `.Original(args)` when it changes nothing.
- Calls of immutable functions whose arguments are constants are evaluated by the optimizer through
  `eval_scalar`, with `rows` 1 and scalar arguments. Failures there are ignored and come back at run time.
- Fail with `expr.SqlError` variants. The text must match DataFusion's, without the prefix.
- Output column names of the functions that override `schema_name` (`get_field`, `array_element`,
  `array_slice`, `timezone`) are in `pkg/expr/display.blood`.

Evaluation gets `col.Arg` values. If every argument is a `Scalar`, return a `Scalar`.
A null argument is a typed null: use `return_field.data_type` for the type of a null result.

## Aggregate, window, table and higher-order functions

They are defined the same way: `add_aggregate`, `add_window`, `add_table`, `add_higher_order`.
The field comments in `pkg/expr/func.blood` name the matching DataFusion trait method where they differ.

- Aggregate: set `nullable: false`, `default_value` and `state_fields` for `count`-like functions.
  `simplify` gets the whole `AggregateFn` expression; use the accessors `agg_args`, `agg_filter` and
  `agg_order_by` in `pkg/expr/parts.blood`. `reversed` names the function to use on reversed input.
- Accumulators are found by `code` as well. Their interface belongs to the author of the family;
  the planner does not depend on it.

`signature.parameter_names` allows named arguments, `corr(x => a, y => b)`. Without names a call that uses
them fails with "does not support named arguments".

## Hooks of the registry

The planner evaluates constants without depending on the packages that can:

- `Registry.cast` casts a constant, for `return_field` functions whose type depends on a constant argument.
  `func` sets it. Without it, constants of another type count as not constant.
- `Registry.fold` computes a constant expression, for table functions, whose arguments must be literals.
  The session sets it to `opt.fold_constant`.
- `Registry.time_zone` is the session's time zone, for functions whose result type contains it.
