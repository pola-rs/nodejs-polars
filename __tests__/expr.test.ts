/* eslint-disable newline-per-chained-call */

import path from "node:path";
import pl, { col, lit } from "../polars";

const df = () => {
  const df = pl.DataFrame({
    bools: [false, true, false],
    bools_nulls: [null, true, false],
    int: [1, 2, 3],
    int_nulls: [1, null, 3],
    bigint: [1n, 2n, 3n],
    bigint_nulls: [1n, null, 3n],
    floats: [1.0, 2.0, 3.0],
    floats_nulls: [1.0, null, 3.0],
    strings: ["foo", "bar", "ham"],
    strings_nulls: ["foo", null, "ham"],
    date: [new Date(), new Date(), new Date()],
    datetime: [13241324, 12341256, 12341234],
  });

  return df.withColumns(
    pl.col("date").cast(pl.Date),
    pl.col("datetime").cast(pl.Datetime("ms")),
    pl.col("strings").cast(pl.Categorical).alias("cat"),
  );
};
describe("expr", () => {
  test("abs", () => {
    const expected = pl.Series("abs", [1, 2, 3]);
    const df = pl.DataFrame({ a: [1, -2, -3] });
    const actual = df.select(col("a").as("abs").abs()).getColumn("abs");
    assertSeriesEqual(actual, expected);
  });
  test("aggregate groups", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: ["a", "b", "c"],
    });
    const expected = pl
      .DataFrame({
        a: [1, 2, 3],
        index: [[0], [1], [2]],
      })
      .withColumn(pl.col("index").cast(pl.List(pl.UInt32)));
    const actual = df
      .withRowIndex()
      .groupBy("a")
      .agg(col("index"))
      .sort({ by: "a" });
    assertFrameEqual(actual, expected);
  });
  test("alias", () => {
    const name = "alias";
    const actual = pl.select(lit("a").alias(name));
    assert.deepStrictEqual(actual.columns[0], name);
  });
  test("and", () => {
    const actual = df().filter(col("bools").eq(false).and(col("int").eq(3)));
    assert.deepStrictEqual(actual.height, 1);
  });
  test("all/any", () => {
    const actual = pl
      .DataFrame({ a: [true, null] })
      .select(
        col("a").all().alias("all_default"),
        col("a").all({ ignoreNulls: false }).alias("all_keep_nulls"),
        col("a").any().alias("any_default"),
      );

    const expected = pl.DataFrame({
      all_default: [true],
      all_keep_nulls: [null],
      any_default: [true],
    });
    assertFrameEqual(actual, expected);
  });
  test("arccos", () => {
    const df = pl.DataFrame({ a: [1, 2] });
    const expected = pl.DataFrame({ arccos: [0.0, Number.NaN] });
    const actual = df.select(col("a").arccos().as("arccos"));
    assertFrameEqual(actual, expected);
  });
  test("arcsin", () => {
    const df = pl.DataFrame({ a: [1, 2] });
    const expected = pl.DataFrame({ arcsin: [1.570796, Number.NaN] });
    const actual = df.select(col("a").arcsin().round(6).as("arcsin"));
    assertFrameEqual(actual, expected);
  });
  test("arcyan", () => {
    const df = pl.DataFrame({ a: [1, 2] });
    const expected = pl.DataFrame({ arctan: [0.785398, 1.107149] });
    const actual = df.select(col("a").arctan().round(6).as("arctan"));
    assertFrameEqual(actual, expected);
  });
  test("arctan2", () => {
    const actual = pl
      .DataFrame({ x: [1.0, 0.0], y: [1.0, 1.0] })
      .select(col("x").arctan2(col("y")).round(6).alias("a"));
    const expected = pl.DataFrame({ a: [0.785398, 0.0] });
    assertFrameEqual(actual, expected);
  });
  test("degrees and radians", () => {
    const asDegrees = pl
      .DataFrame({ a: [Math.PI] })
      .select(col("a").degrees().round(6).alias("a"));
    assertFrameEqual(asDegrees, pl.DataFrame({ a: [180.0] }));

    const asRadians = pl
      .DataFrame({ a: [180] })
      .select(col("a").radians().round(6).alias("a"));
    assertFrameEqual(asRadians, pl.DataFrame({ a: [3.141593] }));
  });
  test("argMax", () => {
    const actual = df().select(col("int").argMax()).row(0)[0];
    assert.deepStrictEqual(actual, 2);
  });
  test("argMin", () => {
    const actual = df().select(col("int").argMin()).row(0)[0];
    assert.deepStrictEqual(actual, 0);
  });
  test.each`
    args                    | expectedSort
    ${undefined}            | ${[1, 0, 3, 2]}
    ${true}                 | ${[2, 3, 0, 1]}
    ${{ descending: true }} | ${[2, 3, 0, 1]}
  `("argSort", ({ args, expectedSort }) => {
    const df = pl.DataFrame({ a: [1, 0, 2, 1.5] });
    const expected = pl.DataFrame({ argSort: expectedSort });
    const actual = df.select(col("a").argSort(args).alias("argSort"));
    assertFrameEqual(actual, expected);
  });
  test("argSort nullsLast honored via object form", () => {
    const df = pl.DataFrame({ a: [1, null, 3, null, 2] });
    // the object overload must respect nullsLast, matching the positional form
    const positional = df
      .select(col("a").argSort(false, true))
      .getColumn("a")
      .toArray();
    const object = df
      .select(col("a").argSort({ descending: false, nullsLast: true }))
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(object, positional);
    assert.deepStrictEqual(object, [0, 4, 2, 1, 3]);
  });
  test("argUnique", () => {
    const df = pl.DataFrame({ a: [1, 1, 4, 1.5] });
    const expected = pl.DataFrame({ argUnique: [0, 2, 3] });
    const actual = df.select(
      col("a").argUnique().cast(pl.Float64).alias("argUnique"),
    );
    assertFrameEqual(actual, expected);
  });
  test("as", () => {
    const name = "as";
    const actual = pl.select(lit("a").as(name));
    assert.deepStrictEqual(actual.columns[0], name);
  });
  test("backwardFill", () => {
    const df = pl.DataFrame({ a: [null, 1, null, 3] });
    const expected = pl.DataFrame({ a: [1, 1, 3, 3] });
    const actual = df.select(col("a").backwardFill());
    assertFrameEqual(actual, expected);
  });
  test("cast", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.Series("a", [1, 2, 3], pl.Int16).toFrame();
    const actual = df.select(col("a").cast(pl.Int16));
    assertFrameEqual(actual, expected);
  });
  test("cast:strict", () => {
    const df = pl.DataFrame({
      a: [11111111111111n, 222222222222222222n, null],
    });

    const fn = () => df.select(col("a").cast(pl.Int16, true));
    assert.throws(fn);
  });
  test("cos", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ cos: [0.540302, -0.416147, -0.989992] });
    const actual = df.select(col("a").cos().round(6).as("cos"));
    assertFrameEqual(actual, expected);
  });
  test("hyperbolic and inverse hyperbolic trig wrappers", () => {
    const df = pl.DataFrame({ a: [1.0, 2.0] });
    assertFrameEqual(
      df.select(col("a").arccosh().round(6).as("arccosh")),
      pl.DataFrame({ arccosh: [0.0, 1.316958] }),
    );
    assertFrameEqual(
      df.select(col("a").arcsinh().round(6).as("arcsinh")),
      pl.DataFrame({ arcsinh: [0.881374, 1.443635] }),
    );
    assertFrameEqual(
      df.select(col("a").cosh().round(6).as("cosh")),
      pl.DataFrame({ cosh: [1.543081, 3.762196] }),
    );

    const tanhDf = pl.DataFrame({ a: [0.5] });
    assertFrameEqual(
      tanhDf.select(col("a").arctanh().round(6).as("arctanh")),
      pl.DataFrame({ arctanh: [0.549306] }),
    );
  });
  test("cot", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ cot: [0.642093, -0.457658, -7.015253] });
    const actual = df.select(col("a").cot().round(6).as("cot"));
    assertFrameEqual(actual, expected);
  });
  test("count", () => {
    const df = pl.DataFrame({ a: [1, 0, 3, 4, 6, 0] });
    const expected = pl.DataFrame({ a: [6] });
    const actual = df.select(col("a").count().cast(pl.Float64));
    assertFrameEqual(actual, expected);
  });
  test("valueCounts", () => {
    const actual = pl
      .DataFrame({ a: [1, 1, 2, 3] })
      .select(col("a").valueCounts(true, false, "count"));

    assert.strictEqual(actual.height, 3);
    assert.strictEqual(actual.width, 1);

    const rows = actual.toRecords() as unknown as Array<{
      a: { count: number };
    }>;
    const counts = rows.map((r) => r.a.count).sort();
    assert.deepStrictEqual(counts, [1, 1, 2]);
  });
  test("uniqueCounts", () => {
    const actual = pl
      .DataFrame({ a: [1, 1, 2, 3] })
      .select(col("a").uniqueCounts().alias("counts"));

    assert.strictEqual(actual.height, 3);
    assert.strictEqual(actual.getColumn("counts").sum(), 4);
  });
  test.each`
    args                 | cumCount
    ${undefined}         | ${[1, 2, 3]}
    ${true}              | ${[3, 2, 1]}
    ${{ reverse: true }} | ${[3, 2, 1]}
  `("$# cumCount", ({ args, cumCount }) => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ a: cumCount });
    const actual = df.select(col("a").cumCount(args).cast(pl.Float64));
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                 | cumMax
    ${undefined}         | ${[1, 1, 2, 2, 3]}
    ${true}              | ${[3, 3, 3, 3, 3]}
    ${{ reverse: true }} | ${[3, 3, 3, 3, 3]}
  `("$# cumMax", ({ args, cumMax }) => {
    const df = pl.DataFrame({ a: [1, 0, 2, 1, 3] });
    const expected = pl.DataFrame({ a: cumMax });
    const actual = df.select(col("a").cumMax(args).cast(pl.Float64));
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                 | cumMin
    ${undefined}         | ${[1, 0, 0, 0, 0]}
    ${true}              | ${[0, 0, 1, 1, 3]}
    ${{ reverse: true }} | ${[0, 0, 1, 1, 3]}
  `("$# cumMin", ({ args, cumMin }) => {
    const df = pl.DataFrame({ a: [1, 0, 2, 1, 3] });
    const expected = pl.DataFrame({ a: cumMin });
    const actual = df.select(col("a").cumMin(args).cast(pl.Float64));
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                 | cumProd
    ${undefined}         | ${[1, 2, 4, 4, 12]}
    ${true}              | ${[12, 12, 6, 3, 3]}
    ${{ reverse: true }} | ${[12, 12, 6, 3, 3]}
  `("$# cumProd", ({ args, cumProd }) => {
    const df = pl.DataFrame({ a: [1, 2, 2, 1, 3] });
    const expected = pl.DataFrame({ a: cumProd });
    const actual = df.select(
      col("a").cast(pl.Int64).cumProd(args).cast(pl.Float64),
    );
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                 | cumSum
    ${undefined}         | ${[1, 3, 5, 6, 9]}
    ${true}              | ${[9, 8, 6, 4, 3]}
    ${{ reverse: true }} | ${[9, 8, 6, 4, 3]}
  `("cumSum", ({ args, cumSum }) => {
    const df = pl.DataFrame({ a: [1, 2, 2, 1, 3] });
    const expected = pl.DataFrame({ a: cumSum });
    const actual = df.select(col("a").cumSum(args).cast(pl.Float64));
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                                  | diff
    ${[1, "ignore"]}                      | ${[null, 2, null, null, 7]}
    ${[{ n: 1, nullBehavior: "ignore" }]} | ${[null, 2, null, null, 7]}
    ${[{ n: 1, nullBehavior: "drop" }]}   | ${[2, null, null, 7]}
    ${[1, "drop"]}                        | ${[2, null, null, 7]}
    ${[2, "drop"]}                        | ${[null, 0, null]}
    ${[{ n: 2, nullBehavior: "drop" }]}   | ${[null, 0, null]}
  `("$# diff", ({ args, diff }: any) => {
    const df = pl.DataFrame({ a: [1, 3, null, 3, 10] });
    const expected = pl.DataFrame({ a: diff });
    const actual = df.select((col("a").diff as any)(...args));
    assertFrameEqual(actual, expected);
  });
  test("dot", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 4],
      b: [2, 2, 2, 2],
    });
    const expected = pl.DataFrame({ a: [20] });

    const actual0 = df.select(col("a").dot(col("b")));
    const actual1 = df.select(col("a").dot("b"));
    assertFrameEqual(actual0, expected);
    assertFrameEqual(actual1, expected);
  });
  test("dropNulls", () => {
    const actual = pl
      .DataFrame({ a: [1, null, 3] })
      .select(col("a").dropNulls().alias("a"));
    assertFrameEqual(actual, pl.DataFrame({ a: [1, 3] }));
  });
  test("dropNans", () => {
    const actual = pl
      .DataFrame({ a: [1.0, Number.NaN, 2.0] })
      .select(col("a").dropNans().alias("a"));
    assertFrameEqual(actual, pl.DataFrame({ a: [1.0, 2.0] }));
  });
  test.each`
    other       | eq
    ${col("b")} | ${[false, true, false]}
    ${lit(1)}   | ${[true, false, false]}
  `("$# eq", ({ other, eq }) => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [2, 2, 2],
    });
    const expected = pl.DataFrame({ eq: eq });
    const actual = df.select(col("a").eq(other).as("eq"));
    assertFrameEqual(actual, expected);
  });
  test("exclude", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [2, 2, 2],
      c: ["mac", "windows", "linux"],
    });
    const expected = pl.DataFrame({ a: [1, 2, 3] });
    const actual = df.select(col("*").exclude("b", "c"));
    assertFrameEqual(actual, expected);
  });
  test("exp", () => {
    const df = pl.DataFrame({ a: [1] });
    const actual = df.select(pl.col("a").exp().round(6));
    const expected = pl.DataFrame({
      a: [Math.round(Math.E * 1_000_000) / 1_000_000],
    });
    assertFrameEqual(actual, expected);
  });
  test("explode", () => {
    const df = pl.DataFrame({
      letters: ["c", "a"],
      nrs: [
        [1, 2],
        [1, 3],
      ],
    });
    const expected = pl.DataFrame({
      nrs: [1, 2, 1, 3],
    });
    const actual = df.select(col("nrs").explode());
    assertFrameEqual(actual, expected);
  });
  test("implode", () => {
    const df = pl.DataFrame({
      nrs: [1, 2, 1, 3],
      strs: ["a", "b", null, "d"],
    });
    const expected = pl.DataFrame({
      nrs: [[1, 2, 1, 3]],
      strs: [["a", "b", null, "d"]],
    });
    const actual = df.select(col("nrs").implode(), col("strs").implode());
    assertFrameEqual(actual, expected);
  });
  test("extend", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 4, 5],
      b: [2, 3, 4, 5, 6],
    });
    const other = pl.Series("c", ["a", "b", "c"]);
    const expected = pl.DataFrame({
      a: [1, 2, 3, 4, 5],
      b: [2, 3, 4, 5, 6],
      c: ["a", "b", "c", null, null],
    });
    const actual = df.withColumn(other.extendConstant({ value: null, n: 2 }));
    assertFrameEqual(actual, expected);
  });
  test("extend:expr", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    const actual = df.select(col("a").extendConstant({ value: 1, n: 2 }));
    const expected = pl.DataFrame({ a: [1, 2, 3, 4, 5, 1, 1] });
    assertFrameEqual(actual, expected);
  });
  test("extend:positional", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 4, 5],
      b: [2, 3, 4, 5, 6],
    });
    const other = pl.Series("c", ["a", "b", "c"]);
    const expected = pl.DataFrame({
      a: [1, 2, 3, 4, 5],
      b: [2, 3, 4, 5, 6],
      c: ["a", "b", "c", "foo", "foo"],
    });
    const actual = df.withColumn(other.extendConstant("foo", 2));
    assertFrameEqual(actual, expected);
  });
  test("extend:expr positional overload", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const actual = df.select(col("a").extendConstant(9, 2));
    const expected = pl.DataFrame({ a: [1, 2, 3, 9, 9] });
    assertFrameEqual(actual, expected);
  });
  test.each`
    replacement | filled
    ${lit(1)}   | ${1}
    ${2}        | ${2}
  `("$# fillNan", ({ replacement, filled }) => {
    const df = pl.DataFrame({
      a: [1, Number.NaN, 2],
      b: [2, 1, 1],
    });
    const expected = pl.DataFrame({ fillNan: [1, filled, 2] });
    const actual = df.select(col("a").fillNan(replacement).as("fillNan"));
    assertFrameEqual(actual, expected);
  });
  test.each`
    fillValue     | filled
    ${"backward"} | ${[1, 2, 2, 9, 9, null]}
    ${"forward"}  | ${[1, 1, 2, 2, 9, 9]}
    ${"mean"}     | ${[1, 4, 2, 4, 9, 4]}
    ${"min"}      | ${[1, 1, 2, 1, 9, 1]}
    ${"max"}      | ${[1, 9, 2, 9, 9, 9]}
    ${"zero"}     | ${[1, 0, 2, 0, 9, 0]}
    ${"one"}      | ${[1, 1, 2, 1, 9, 1]}
    ${-1}         | ${[1, -1, 2, -1, 9, -1]}
  `("$# fillNull:'$fillValue'", ({ fillValue, filled }) => {
    const df = pl.DataFrame({ a: [1, null, 2, null, 9, null] });
    const expected = pl.DataFrame({ fillNull: filled });
    const actual = df.select(col("a").fillNull(fillValue).as("fillNull"));
    assertFrameEqual(actual, expected);
  });
  test("filter", () => {
    const df = pl.DataFrame({ a: [-1, 2, -3, 4] });
    const expected = pl.DataFrame({ a: [2, 4] });
    const actual = df.select(col("a").filter(col("a").gt(0)));
    assertFrameEqual(actual, expected);
  });
  test("first", () => {
    const df = pl.DataFrame({ a: [0, 1, 2] });
    const expected = pl.DataFrame({ a: [0] });
    const actual = df.select(col("a").first());
    assertFrameEqual(actual, expected);
  });
  test("flatten", () => {
    const df = pl.DataFrame({
      letters: ["c", "a"],
      nrs: [
        [1, 2],
        [1, 3],
      ],
    });
    const expected = pl.DataFrame({
      nrs: [1, 2, 1, 3],
    });
    const actual = df.select(col("nrs").flatten());
    assertFrameEqual(actual, expected);
  });
  test("floor", () => {
    const df = pl.DataFrame({ a: [0.2, 1, 2.9] });
    const expected = pl.DataFrame({ a: [0, 1, 2] });
    const actual = df.select(col("a").floor());
    assertFrameEqual(actual, expected);
  });
  test("forwardFill", () => {
    const df = pl.DataFrame({ a: [1, null, 2, null, 9, null] });
    const expected = pl.DataFrame({ forwardFill: [1, 1, 2, 2, 9, 9] });
    const actual = df.select(col("a").forwardFill().as("forwardFill"));
    assertFrameEqual(actual, expected);
  });
  test("gt", () => {
    const df = pl.DataFrame({ a: [0, 1, 2, -1] });
    const expected = pl.DataFrame({ a: [false, true, true, false] });
    const actual = df.select(col("a").gt(0));
    assertFrameEqual(actual, expected);
  });
  test("gtEq", () => {
    const df = pl.DataFrame({ a: [0, 1, 2, -1] });
    const expected = pl.DataFrame({ a: [true, true, true, false] });
    const actual = df.select(col("a").gtEq(0));
    assertFrameEqual(actual, expected);
  });
  test("gather", () => {
    const df = pl.DataFrame({ a: [1, 2, 2, 3, 3, 8, null, 1] });
    const expected = pl.DataFrame({ "gather:array": [1, 2, 3, 8] });
    const arr = [0, 2, 3, 5];
    let actual = df.select(col("a").gather(arr).as("gather:array"));
    assertFrameEqual(actual, expected);
    const s = pl.Series("a", arr);
    actual = df.select(col("a").gather(s).as("gather:array"));
    assertFrameEqual(actual, expected);
  });
  test("gatherEvery", () => {
    const df = pl.DataFrame({ a: [1, 1, 2, 2, 3, 3, 8, null, 1] });
    let expected = pl.DataFrame({ everyother: [1, 2, 3, 8, 1] });
    let actual = df.select(col("a").gatherEvery(2).as("everyother"));
    assertFrameEqual(actual, expected);
    expected = pl.DataFrame({ everyother: [2, 3, 8, 1] });
    actual = df.select(col("a").gatherEvery(2, 2).as("everyother"));
    assertFrameEqual(actual, expected);
  });
  test.each`
    args                   | hashValue
    ${[0]}                 | ${11654340066941867156n}
    ${[{ k0: 1n, k1: 1 }]} | ${4783439339143683609n}
  `("$# hash", ({ args, hashValue }) => {
    const df = pl.DataFrame({ a: [1] });
    const expected = pl.DataFrame({ hash: [hashValue] });
    const actual = df.select((col("a").hash as any)(...args).as("hash"));
    assertFrameEqual(actual, expected);
  });
  test("head", () => {
    const df = pl.DataFrame({ a: [0, 1, 2] });
    const expected = pl.DataFrame({ a: [0, 1] });
    const actual0 = df.select(col("a").head(2));
    const actual1 = df.select(col("a").head({ length: 2 }));
    assertFrameEqual(actual0, expected);
    assertFrameEqual(actual1, expected);
  });
  test("interpolate", () => {
    const df = pl.DataFrame({ a: [0, null, 2] });
    const expected = pl.DataFrame({ a: [0, 1, 2] });
    const actual = df.select(col("a").interpolate());
    assertFrameEqual(actual, expected);
  });
  test("isDuplicated", () => {
    const df = pl.DataFrame({ a: [0, 1, 2, 2] });
    const expected = pl.DataFrame({ a: [false, false, true, true] });
    const actual = df.select(col("a").isDuplicated());
    assertFrameEqual(actual, expected);
  });
  test("isFinite", () => {
    const df = pl.DataFrame({ a: [0, Number.POSITIVE_INFINITY, 1] });
    const expected = pl.DataFrame({ a: [true, false, true] });
    const actual = df.select(col("a").isFinite());
    assertFrameEqual(actual, expected);
  });
  test("isFirstDistinct", () => {
    const df = pl.DataFrame({ a: [0, 1, 2, 2] });
    const expected = pl.DataFrame({ a: [true, true, true, false] });
    const actual = df.select(col("a").isFirstDistinct());
    assertFrameEqual(actual, expected);
  });
  test("isIn:list", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ a: [true, true, false] });
    const actual = df.select(col("a").isIn([1, 2]));
    assertFrameEqual(actual, expected);
  });
  test("isIn:expr-eval", () => {
    const df = pl.DataFrame({
      sets: [
        [1, 2, 3],
        [1, 2],
        [9, 10],
      ],
      optional_members: [1, 2, 3],
    });
    const expected = pl.DataFrame({ isIn: [true, true, false] });
    const actual = df.select(col("optional_members").isIn("sets").as("isIn"));
    assertFrameEqual(actual, expected);
  });
  test("isIn:expr", () => {
    const df = pl.DataFrame({
      sets: [
        [1, 2, 3],
        [1, 2],
        [9, 10],
      ],
      optional_members: [1, 2, 3],
    });
    const expected = pl.DataFrame({ isIn: [true, true, false] });
    const actual = df.select(
      col("optional_members").isIn(col("sets")).as("isIn"),
    );
    assertFrameEqual(actual, expected);
  });
  test("isInfinite", () => {
    const df = pl.DataFrame({ a: [0, Number.POSITIVE_INFINITY, 1] });
    const expected = pl.DataFrame({ a: [false, true, false] });
    const actual = df.select(col("a").isInfinite());
    assertFrameEqual(actual, expected);
  });
  test("isNan", () => {
    const df = pl.DataFrame({ a: [1, Number.NaN, 2] });
    const expected = pl.DataFrame({ isNan: [false, true, false] });
    const actual = df.select(col("a").isNan().as("isNan"));
    assertFrameEqual(actual, expected);
  });
  test("isNotNan", () => {
    const df = pl.DataFrame({ a: [1, Number.NaN, 2] });
    const expected = pl.DataFrame({ isNotNan: [true, false, true] });
    const actual = df.select(col("a").isNotNan().as("isNotNan"));
    assertFrameEqual(actual, expected);
  });
  test("isNull", () => {
    const df = pl.DataFrame({ a: [1, null, 2] });
    const expected = pl.DataFrame({ isNull: [false, true, false] });
    const actual = df.select(col("a").isNull().as("isNull"));
    assertFrameEqual(actual, expected);
  });
  test("isNotNull", () => {
    const df = pl.DataFrame({ a: [1, null, 2] });
    const expected = pl.DataFrame({ isNotNull: [true, false, true] });
    const actual = df.select(col("a").isNotNull().as("isNotNull"));
    assertFrameEqual(actual, expected);
  });
  test("nullCount", () => {
    const expected = pl.DataFrame({ nullCount: [1] });
    const actual = df().select(col("int_nulls").nullCount().as("nullCount"));
    assertFrameEqual(actual, expected);
  });
  test("isUnique", () => {
    const df = pl.DataFrame({ a: [1, 1, 2] });
    const expected = pl.DataFrame({ isUnique: [false, false, true] });
    const actual = df.select(col("a").isUnique().as("isUnique"));
    assertFrameEqual(actual, expected);
  });
  test("keepName", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: ["a", "b", "c"],
    });
    const expected = pl.DataFrame({
      a: [1, 2, 3],
      b: [["a"], ["b"], ["c"]],
    });
    const actual = df
      .groupBy("a")
      .agg(col("b").implode().keepName())
      .sort({ by: "a" });
    assertFrameEqual(actual, expected);
  });
  test("kurtosis", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3, 4] });
    const expected = pl.DataFrame({
      kurtosis: [-1.044],
    });
    const actual = df.select(
      col("a").kurtosis().round({ decimals: 3 }).as("kurtosis"),
    );
    assertFrameEqual(actual, expected);
  });
  test("last", () => {
    const expected = pl.DataFrame({ last: [3] });
    const actual = df().select(col("int").last().as("last"));
    assertFrameEqual(actual, expected);
  });
  test("len", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 3, 3],
      b: ["a", "a", "b", "a", "a"],
    });
    const actual = df.select(pl.len());
    const expected = pl.DataFrame({ len: [5] });
    assertFrameEqual(actual, expected);

    const actual2 = df.withColumn(pl.len());
    const expected2 = df.withColumn(pl.lit(5).alias("len"));
    assertFrameEqual(actual2, expected2);

    const actual3 = df.withColumn(pl.intRange(pl.len()).alias("index"));
    const expected3 = df.withColumn(
      pl.Series("index", [0, 1, 2, 3, 4], pl.Int64),
    );
    assertFrameEqual(actual3, expected3);

    const actual4 = df.groupBy("b").agg(pl.len());
    assert.deepStrictEqual(actual4.shape, { height: 2, width: 2 });
  });
  test("list", () => {
    const df = pl.DataFrame({ a: ["a", "b", "c"], b: [1, 2, 3] });
    const expected = pl.DataFrame({ list: [["a", "b", "c"]] });
    const actual = df.select(col("a").implode().alias("list"));
    assertFrameEqual(actual, expected);
  });
  test("log1p", () => {
    const df = pl.DataFrame({ a: [0, 1, 3] });
    const expected = pl.DataFrame({ log1p: [0.0, 0.693147, 1.386294] });
    const actual = df.select(col("a").log1p().round(6).as("log1p"));
    assertFrameEqual(actual, expected);
  });
  test("lowerBound", () => {
    const df = pl.DataFrame([
      pl.Series("int16", [1, 2, 3], pl.Int16),
      pl.Series("int32", [1, 2, 3], pl.Int32),
      pl.Series("uint16", [1, 2, 3], pl.UInt16),
      pl.Series("uint32", [1, 2, 3], pl.UInt32),
      pl.Series("uint64", [1n, 2n, 3n], pl.UInt64),
    ]);

    const expected = pl.DataFrame([
      pl.Series("int16", [-32768], pl.Int16),
      pl.Series("int32", [-2147483648], pl.Int32),
      pl.Series("uint16", [0], pl.UInt16),
      pl.Series("uint32", [0], pl.UInt32),
      pl.Series("uint64", [0n], pl.UInt64),
    ]);

    const actual = df.select(col("*").lowerBound());
    assertFrameStrictEqual(actual, expected);
  });
  test("lt", () => {
    const expected = pl.DataFrame({ lt: [true, false, false] });
    const actual = df().select(col("int").lt(2).as("lt"));
    assertFrameEqual(actual, expected);
  });
  test("ltEq", () => {
    const expected = pl.DataFrame({ lt: [true, true, false] });
    const actual = df().select(col("int").ltEq(2).as("lt"));
    assertFrameEqual(actual, expected);
  });
  test("log", () => {
    let df = pl.DataFrame({ a: [1, 2, 3] });
    let actual = df.select(col("a").log(2).round(6).as("log"));
    let expected = pl.DataFrame({ log: [0.0, 1.0, 1.584963] });
    assertFrameEqual(actual, expected);
    df = pl.DataFrame({ a: [2] });
    actual = df.select(col("a").log().as("log"));
    expected = pl.DataFrame({ log: [Math.LN2] });
    assertFrameEqual(actual, expected);
  });
  test("max", () => {
    const expected = pl.DataFrame({ max: [3] });
    const actual = df().select(col("int").max().as("max"));
    assertFrameEqual(actual, expected);
  });
  test("mean", () => {
    const expected = pl.DataFrame({ mean: [2] });
    const actual = df().select(col("int").mean().as("mean"));
    assertFrameEqual(actual, expected);
  });
  test("median", () => {
    const expected = pl.DataFrame({ median: [2] });
    const actual = df().select(col("int").median().as("median"));
    assertFrameEqual(actual, expected);
  });
  test("min", () => {
    const expected = pl.DataFrame({ min: [1] });
    const actual = df().select(col("int").min().as("min"));
    assertFrameEqual(actual, expected);
  });
  test("mode", () => {
    const df = pl.DataFrame({ a: [2, 2, 1, 3, 4, 1, 2] });
    const expected = pl.DataFrame({ mode: [2] });
    const actual = df.select(
      col("a").cast(pl.Int64).mode().cast(pl.Float64).as("mode"),
    );
    assertFrameEqual(actual, expected);
  });
  test("neq", () => {
    const df = pl.DataFrame({ a: [0, 1, 2] });
    const expected = pl.DataFrame({ neq: [true, false, true] });
    const actual = df.select(col("a").neq(1).as("neq"));
    assertFrameEqual(actual, expected);
  });
  test("not", () => {
    const expected = pl.DataFrame({ not: [true, false, true] });
    const actual = df().select(col("bools").not().as("not"));
    assertFrameEqual(actual, expected);
  });
  test("nUnique", () => {
    const expected = pl.DataFrame({ nUnique: [3] });
    const actual = df().select(col("int").nUnique().as("nUnique"));
    assertFrameEqual(actual, expected);
  });
  test("or", () => {
    const df = pl.DataFrame({
      a: [0, null, 1],
      b: [0, 1, 2],
    });
    const expected = pl.DataFrame({
      a: [null, 1],
      b: [1, 2],
    });
    const actual = df.where(col("a").isNull().or(col("b").eq(2)));
    assertFrameEqual(actual, expected);
  });
  test("over", () => {
    const df = pl.DataFrame({
      groups: [1, 1, 2, 2],
      values: [1, 2, 3, 4],
    });
    const expected = pl.DataFrame({
      groups: [1, 1, 2, 2],
      sum_groups: [2, 2, 4, 4],
    });
    const actual = df.select(
      col("groups"),
      col("groups").sum().over("groups").alias("sum_groups"),
    );
    assertFrameEqual(actual, expected);
  });
  test("pow", () => {
    const expected = pl.DataFrame({ pow: [1, 4, 9] });
    const actual = df().select(col("int").pow(2).as("pow"));
    assertFrameEqual(actual, expected);
  });
  test("pow:named", () => {
    const df = pl.DataFrame({ a: [2, 5, 10] });
    const expected = pl.DataFrame({ pow: [4, 25, 100] });
    const actual = df.select(col("a").pow({ exponent: 2 }).as("pow"));
    assertFrameEqual(actual, expected);
  });
  test("prefix", () => {
    const expected = pl.DataFrame({ prefixed_int: [1, 2, 3] });
    const actual = df().select(col("int").prefix("prefixed_"));
    assertFrameEqual(actual, expected);
  });
  test("prefix", () => {
    const actual = df().select(col("int").product().alias("product"));
    const expected = pl.DataFrame({ product: [6] });
    assertFrameEqual(actual, expected);
  });
  test("quantile", () => {
    const expected = pl.DataFrame({ quantile: [2] });
    const actual = df().select(col("int").quantile(0.5).as("quantile"));
    assertFrameEqual(actual, expected);
  });
  test("quantile with expr", () => {
    const expected = pl.DataFrame({ quantile: [2] });
    const actual = df().select(col("int").quantile(lit(0.5)).as("quantile"));
    assertFrameEqual(actual, expected);
  });

  test.each`
    rankMethod               | ranking
    ${"average"}             | ${[2, 4, 6.5, 4, 4, 6.5, 1]}
    ${"min"}                 | ${[2, 3, 6, 3, 3, 6, 1]}
    ${"max"}                 | ${[2, 5, 7, 5, 5, 7, 1]}
    ${"dense"}               | ${[2, 3, 4, 3, 3, 4, 1]}
    ${"ordinal"}             | ${[2, 3, 6, 4, 5, 7, 1]}
    ${{ method: "average" }} | ${[2, 4, 6.5, 4, 4, 6.5, 1]}
    ${{ method: "min" }}     | ${[2, 3, 6, 3, 3, 6, 1]}
    ${{ method: "max" }}     | ${[2, 5, 7, 5, 5, 7, 1]}
    ${{ method: "dense" }}   | ${[2, 3, 4, 3, 3, 4, 1]}
    ${{ method: "ordinal" }} | ${[2, 3, 6, 4, 5, 7, 1]}
  `("rank: $rankMethod", ({ rankMethod, ranking }) => {
    const df = pl.DataFrame({ a: [1, 2, 3, 2, 2, 3, 0] });
    const expected = pl.DataFrame({ rank: ranking });
    const actual = df.select(col("a").rank(rankMethod).alias("rank"));
    assertFrameEqual(actual, expected);
  });

  test("reinterpret", () => {
    const df = pl.DataFrame([pl.Series("a", [1n, 2n, 3n], pl.UInt64)]);
    const expected = pl.Series("a", [1, 2, 3], pl.Int64);
    const actual = df.select(col("a").reinterpret()).getColumn("a");
    assertSeriesStrictEqual(actual, expected);
  });
  test("repeatBy", () => {
    const df = pl.DataFrame({
      a: ["a", "b", "c"],
      n: [1, 2, 1],
    });
    const expected = pl.DataFrame({
      repeated: [["a"], ["b", "b"], ["c"]],
    });
    const actual = df.select(col("a").repeatBy("n").as("repeated"));
    assertFrameEqual(actual, expected);
  });
  test("reverse", () => {
    const df = pl.DataFrame({ a: ["a", "b", "c"] });
    const expected = pl.DataFrame({
      a: ["a", "b", "c"],
      reversed_a: ["c", "b", "a"],
    });
    const actual = df.withColumn(col("a").reverse().prefix("reversed_"));
    assertFrameEqual(actual, expected);
  });
  test("round", () => {
    const df = pl.DataFrame({ a: [1.00123, 2.32878, 3.3349999] });
    const expected = pl.DataFrame({ rounded: [1, 2.33, 3.33] });
    const actual = df.select(col("a").round({ decimals: 2 }).as("rounded"));
    assertFrameStrictEqual(actual, expected);
  });
  test("round:halfawayfromzero:opt", () => {
    const df = pl.DataFrame({ a: [1.00523, 2.35878, 3.3349999] });
    const expected = pl.DataFrame({ rounded: [1.01, 2.36, 3.33] });
    const actual = df.select(
      col("a").round({ decimals: 2, mode: "halfawayfromzero" }).as("rounded"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("round:halfawayfromzero", () => {
    const df = pl.DataFrame({ a: [1.00523, 2.35878, 3.3349999] });
    const expected = pl.DataFrame({ rounded: [1.01, 2.36, 3.33] });
    const actual = df.select(
      col("a").round(2, "halfawayfromzero").as("rounded"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("sample", () => {
    const df = pl.DataFrame({ n: [1, 2, 3] });
    let actual = df.withColumns(
      col("n")
        .sample({ frac: 1, withReplacement: true, seed: 1 })
        .alias("sample"),
    );
    let expected = pl.DataFrame({ n: [1, 2, 3], sample: [3, 3, 1] });
    assertFrameEqual(actual, expected);
    actual = df.withColumns(
      col("n").sample({ n: 3, withReplacement: true, seed: 1 }).alias("sample"),
    );
    expected = pl.DataFrame({ n: [1, 2, 3], sample: [3, 3, 1] });
    actual = df.withColumns(col("n").sample(3).alias("sample"));
    expected = pl.DataFrame({ n: [1, 2, 3], sample: [1, 2, 3] });
    assertFrameEqual(actual, expected);
  });
  test("toPhysical", () => {
    const actual = pl
      .DataFrame({ a: ["x", "y", "x"] })
      .select(col("a").cast(pl.Categorical).toPhysical().alias("a"));
    assert.strictEqual(actual.height, 3);
    assert.strictEqual(actual.dtypes[0].variant, "UInt32");
  });
  test("sample:invalid args", () => {
    assert.throws(() => (col("n") as any).sample({}), TypeError);
  });
  test("shift", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4] });
    const expected = pl.DataFrame({
      a: [1, 2, 3, 4],
      one: [null, 1, 2, 3],
      negative_one: [2, 3, 4, null],
      two: [null, null, 1, 2],
    });
    const shifts = pl
      .DataFrame({
        name: ["one", "negative_one", "two"],
        values: [1, -1, 2],
      })
      .map(([name, value]) => col("a").shift(value).as(name));
    const actual = df.select(col("a"), ...shifts);
    assertFrameStrictEqual(actual, expected);
  });
  test("shiftAndFill", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4] });
    const expected = pl.DataFrame({
      a: [1, 2, 3, 4],
      one: [0, 1, 2, 3],
      negative_one: [2, 3, 4, 99],
      two: [2, 2, 1, 2],
    });
    const shifts = [
      ["one", 1, 0],
      ["negative_one", -1, 99],
      ["two", 2, 2],
    ].map(([name, periods, fillValue]: any[]) => {
      return col("a").shiftAndFill({ periods, fillValue }).as(name);
    });
    const actual = df.select(col("a"), ...shifts);
    assertFrameStrictEqual(actual, expected);
  });
  test("sin", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ sin: [0.841471, 0.909297, 0.14112] });
    const actual = df.select(col("a").sin().round(6).as("sin"));
    assertFrameEqual(actual, expected);
  });
  test("sinh", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    const expected = pl.DataFrame({ sinh: [1.175201, 3.62686, 10.017875] });
    const actual = df.select(col("a").sinh().round(6).as("sinh"));
    assertFrameEqual(actual, expected);
  });
  test("skew", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3] });
    const expected = pl.DataFrame({
      "skew:bias=true": ["-0.49338220021815865"],
      "skew:bias=false": ["-0.8545630383279712"],
    });
    const actual = df.select(
      col("a")
        .cast(pl.UInt64)
        .skew()
        .cast(pl.Utf8) // casted to string to retain precision when extracting to JS
        .as("skew:bias=true"),
      col("a")
        .cast(pl.UInt64)
        .skew({ bias: false })
        .cast(pl.Utf8) // casted to string to retain precision when extracting to JS
        .as("skew:bias=false"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("slice", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4] });
    const expected = pl.DataFrame({
      "slice(0,2)": [1, 2],
      "slice(-2,2)": [3, 4],
      "slice(1,2)": [2, 3],
    });
    const actual = df.select(
      col("a").slice(0, 2).as("slice(0,2)"),
      col("a").slice(-2, 2).as("slice(-2,2)"),
      col("a").slice({ offset: 1, length: 2 }).as("slice(1,2)"),
    );
    assertFrameEqual(actual, expected);
  });
  test("sort", () => {
    const df = pl.DataFrame({
      a: [1, null, 2, 0],
      b: [null, "a", "b", "a"],
    });
    const expected = pl.DataFrame({
      a_sorted_default: [null, 0, 1, 2],
      a_sorted_reverse: [null, 2, 1, 0],
      a_sorted_nulls_last: [0, 1, 2, null],
      a_sorted_reverse_nulls_last: [2, 1, 0, null],
      b_sorted_default: [null, "a", "a", "b"],
      b_sorted_reverse: [null, "b", "a", "a"],
      b_sorted_nulls_last: ["a", "a", "b", null],
      b_sorted_reverse_nulls_last: ["b", "a", "a", null],
    });
    const a = col("a");
    const b = col("b");
    const actual = df.select(
      a.sort().as("a_sorted_default"),
      a.sort({ descending: true }).as("a_sorted_reverse"),
      a.sort({ nullsLast: true }).as("a_sorted_nulls_last"),
      a
        .sort({ descending: true, nullsLast: true })
        .as("a_sorted_reverse_nulls_last"),
      b.sort().as("b_sorted_default"),
      b.sort({ descending: true }).as("b_sorted_reverse"),
      b.sort({ nullsLast: true }).as("b_sorted_nulls_last"),
      b
        .sort({ descending: true, nullsLast: true })
        .as("b_sorted_reverse_nulls_last"),
    );
    assertFrameEqual(actual, expected);
  });

  test("sortBy", () => {
    const df = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      name: ["foo", "bar", "baz", "boo"],
      value: [1, 2, 1.5, -1],
    });

    const expected = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      name: ["foo", "bar", "baz", "boo"],
      value: [1, 2, 1.5, -1],
      name_max: ["bar", "bar", "baz", "baz"],
      value_max: [2, 2, 1.5, 1.5],
    });

    const actual = df.withColumns(
      pl
        .col(["name", "value"])
        .sortBy("value")
        .last()
        .over("label")
        .suffix("_max"),
    );
    assertFrameEqual(actual, expected);
  });
  test("sortBy:named", () => {
    const df = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      name: ["foo", "bar", "baz", "boo"],
      value: [1, 2, 1.5, -1],
    });

    const expected = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      name: ["foo", "bar", "baz", "boo"],
      value: [1, 2, 1.5, -1],
      name_min: ["foo", "foo", "boo", "boo"],
      value_min: [1, 1, -1, -1],
    });

    const actual = df.withColumns(
      pl
        .col(["name", "value"])
        .sortBy({ by: [pl.col("value")], descending: [true] })
        .last()
        .over("label")
        .suffix("_min"),
    );
    assertFrameEqual(actual, expected);
  });

  test("std", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 10, 200] });
    const expected = pl.DataFrame({ std: ["87.73"] });
    const actual = df.select(
      col("a").std().round({ decimals: 2 }).cast(pl.Utf8).as("std"),
    );
    assertFrameEqual(actual, expected);
  });
  test("suffix", () => {
    const df = pl.DataFrame({ a: [2, 5, 10] });
    const expected = pl.DataFrame({ a_suffixed: [2, 5, 10] });
    const actual = df.select(col("a").suffix("_suffixed"));
    assertFrameEqual(actual, expected);
  });
  test("sum", () => {
    const df = pl.DataFrame({ a: [2, 5, 10] });
    const expected = pl.DataFrame({ sum: [17] });
    const actual = df.select(col("a").sum().as("sum"));
    assertFrameEqual(actual, expected);
  });
  test("tail", () => {
    const df = pl.DataFrame({ a: [1, 2, 2, 3, 3, 8, null, 1] });
    const expected = pl.DataFrame({
      tail3: [8, null, 1],
    });
    const actual = df.select(col("a").tail(3).as("tail3"));
    assertFrameEqual(actual, expected);
  });
  test("tan", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    let expected = pl.DataFrame({ tan: [1.557408, -2.18504, -0.142547] });
    let actual = df.select(col("a").tan().round(6).as("tan"));
    assertFrameEqual(actual, expected);
    expected = pl.DataFrame({ tan: [0.761594, 0.964028, 0.995055] });
    actual = df.select(col("a").tanh().round(6).as("tan"));
    assertFrameEqual(actual, expected);
  });
  test("unique", () => {
    const df = pl.DataFrame({ a: [2, 3, 1, 2, 1, 3, 8, null, 1] });
    let expected = pl.DataFrame({ uniques: [1, 2, 3, 8, null] });
    let actual = df.select(
      col("a").unique().sort({ nullsLast: true }).as("uniques"),
    );
    assertFrameEqual(actual, expected);
    expected = pl.DataFrame({ uniques: [2, 3, 1, 8, null] });
    actual = df.select(col("a").unique(true).as("uniques"));
    assertFrameEqual(actual, expected);
    actual = df.select(col("a").unique({ maintainOrder: true }).as("uniques"));
    assertFrameEqual(actual, expected);
  });
  test("upperBound", () => {
    const df = pl.DataFrame([
      pl.Series("int16", [1, 2, 3], pl.Int16),
      pl.Series("int32", [1, 2, 3], pl.Int32),
      pl.Series("uint16", [1, 2, 3], pl.UInt16),
      pl.Series("uint32", [1, 2, 3], pl.UInt32),
      pl.Series("uint64", [1n, 2n, 3n], pl.UInt64),
    ]);
    const expected = pl.DataFrame([
      pl.Series("int16", [32767], pl.Int16),
      pl.Series("int32", [2147483647], pl.Int32),
      pl.Series("uint16", [65535], pl.UInt16),
      pl.Series("uint32", [4294967295], pl.UInt32),
      pl.Series("uint64", [18446744073709551615n], pl.UInt64),
    ]);
    const actual = df.select(col("*").upperBound());
    assertFrameStrictEqual(actual, expected);
  });
  test("var", () => {
    const df = pl.DataFrame({ a: [1, 1, 2, 3, 8, null] });
    const expected = pl.DataFrame({
      var: [8.5],
    });
    const actual = df.select(col("a").var().as("var"));
    assertFrameEqual(actual, expected);
  });
});
describe("expr.str", () => {
  test("concat", () => {
    const df = pl.DataFrame({ os: ["kali", "debian", "ubuntu"] });
    const expected = "kali,debian,ubuntu";
    const actualFromSeries = df.getColumn("os").str.concat(",")[0];

    const actual = df.select(col("os").str.concat(",")).row(0)[0];
    assert.deepStrictEqual(actual, expected);
    assert.deepStrictEqual(actualFromSeries, expected);
  });
  test("contains", () => {
    const df = pl.DataFrame({
      os: ["linux-kali", "linux-debian", "windows-vista"],
    });
    const expected = pl.DataFrame({
      os: ["linux-kali", "linux-debian", "windows-vista"],
      isLinux: [true, true, false],
    });
    const seriesActual = df
      .getColumn("os")
      .str.contains("linux")
      .rename("isLinux");
    const actual = df.withColumn(col("os").str.contains("linux").as("isLinux"));
    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("isLinux"));
  });
  test("contains:expr", () => {
    const df = pl.DataFrame({
      os: ["linux-kali", "linux-debian", "windows-vista"],
      name: ["kali", "debian", "macos"],
    });
    const expected = df.withColumn(
      pl.Series("isLinux", [true, true, false], pl.Bool),
    );
    const actual = df.withColumn(
      col("os").str.contains(pl.col("name")).as("isLinux"),
    );
    assertFrameEqual(actual, expected);
  });
  test("contains:regex", () => {
    const df = pl.DataFrame({
      a: ["Foo", "foo", "FoO"],
    });

    const re = /foo/i;
    const expected = pl.DataFrame({
      a: ["Foo", "foo", "FoO"],
      contains: [true, true, true],
    });
    const seriesActual = df.getColumn("a").str.contains(re).rename("contains");
    const actual = df.withColumn(col("a").str.contains(re).as("contains"));
    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("contains"));
  });
  test("contains:regex2", () => {
    const df = pl.DataFrame({ txt: ["Crab", "cat and dog", "rab$bit", null] });
    const actual = df.select(
      pl.col("txt"),
      pl.col("txt").str.contains("cat|bit").alias("regex"),
      pl.col("txt").str.contains("rab$", true).alias("literal"),
    );
    const expected = df.withColumns(
      pl.Series("regex", [false, true, true, null], pl.Bool),
      pl.Series("literal", [false, false, true, null], pl.Bool),
    );
    assertFrameEqual(actual, expected);
  });
  test("endsWith", () => {
    const df = pl.DataFrame({
      fruits: ["apple", "mango", null],
    });
    const expected = df.withColumn(
      pl.Series("has_suffix", [false, true, null], pl.Bool),
    );
    const actual = df.withColumn(
      col("fruits").str.endsWith("go").as("has_suffix"),
    );
    assertFrameEqual(actual, expected);
  });
  test("endsWith:expr", () => {
    const df = pl.DataFrame({
      fruits: ["apple", "mango", "banana"],
      suffix: ["le", "go", "nu"],
    });
    const expected = df.withColumn(
      pl.Series("has_suffix", [true, true, false], pl.Bool),
    );
    const actual = df.withColumn(
      col("fruits").str.endsWith(pl.col("suffix")).as("has_suffix"),
    );
    assertFrameEqual(actual, expected);
  });
  test("startsWith", () => {
    const df = pl.DataFrame({
      fruits: ["apple", "mango", null],
    });
    const expected = df.withColumn(
      pl.Series("has_prefix", [true, false, null], pl.Bool),
    );
    const actual = df.withColumn(
      col("fruits").str.startsWith("app").as("has_prefix"),
    );
    assertFrameEqual(actual, expected);
  });
  test("startsWith:expr", () => {
    const df = pl.DataFrame({
      fruits: ["apple", "mango", "banana"],
      prefix: ["app", "na", "ba"],
    });
    const expected = df.withColumn(
      pl.Series("has_prefix", [true, false, true], pl.Bool),
    );
    const actual = df.withColumn(
      col("fruits").str.startsWith(pl.col("prefix")).as("has_prefix"),
    );
    assertFrameEqual(actual, expected);
  });
  test("split", () => {
    const df = pl.DataFrame({ a: ["ab,cd", "e,fg", "h"] });
    const expected = pl.DataFrame({
      split: [["ab", "cd"], ["e", "fg"], ["h"]],
    });
    const actual = df.select(col("a").str.split(",").as("split"));
    const actualFromSeries = df
      .getColumn("a")
      .str.split(",")
      .rename("split")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("split inclusive", () => {
    const s = pl.Series("a", ["a,b,c", "a,b,", ",", "abc", "", null]);
    // same values as py-polars 2.2.0
    const inclusive = [
      ["a,", "b,", "c"],
      ["a,", "b,"],
      [","],
      ["abc"],
      [],
      null,
    ];
    const exclusive = [
      ["a", "b", "c"],
      ["a", "b", ""],
      ["", ""],
      ["abc"],
      [""],
      null,
    ];
    const cases: [any, unknown[]][] = [
      [true, inclusive],
      [{ inclusive: true }, inclusive],
      [undefined, exclusive],
      [false, exclusive],
      [{ inclusive: false }, exclusive],
      [{}, exclusive],
    ];
    for (const [options, expected] of cases) {
      assert.deepStrictEqual(s.str.split(",", options).toArray(), expected);
      const fromExpr = s.toFrame().select(col("a").str.split(",", options));
      assert.deepStrictEqual(fromExpr.getColumn("a").toArray(), expected);
    }
    assert.deepStrictEqual(
      pl.Series(["a, b, c"]).str.split(", ", true).toArray(),
      [["a, ", "b, ", "c"]],
    );
    assert.deepStrictEqual(pl.Series(["abc"]).str.split("", true).toArray(), [
      ["a", "b", "c"],
    ]);
  });
  test("extract", () => {
    const df = pl.DataFrame({
      a: [
        "http://vote.com/ballon_dor?candidate=messi&ref=polars",
        "http://vote.com/ballon_dor?candidat=jorginho&ref=polars",
        "http://vote.com/ballon_dor?candidate=ronaldo&ref=polars",
      ],
    });
    const expected = pl.DataFrame({
      candidate: ["messi", null, "ronaldo"],
    });

    const seriesActual = df
      .getColumn("a")
      .str.extract(/candidate=(\w+)/, 1)
      .rename("candidate")
      .toFrame();

    const actual = df.select(
      col("a")
        .str.extract(/candidate=(\w+)/, 1)
        .as("candidate"),
    );
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("jsonDecode", () => {
    const df = pl.DataFrame({
      json: [
        '{"a":1, "b": true}',
        '{"a": null, "b": null }',
        '{"a":2, "b": false}',
      ],
    });
    const dtype = pl.Struct([
      new pl.Field("a", pl.Int64),
      new pl.Field("b", pl.Bool),
    ]);
    const actual = df.select(pl.col("json").str.jsonDecode(dtype));
    const expected = pl.DataFrame({
      json: [{ a: 1, b: true }, "null", { a: 2, b: false }],
    });
    assertFrameEqual(actual, expected);
    {
      const s = pl.Series(["[1, 2, 3]", null, "[4, 5, 6]"]);
      const dtype = pl.List(pl.Int64);
      const expSeries = pl.Series([[1, 2, 3], null, [4, 5, 6]]);
      assertSeriesEqual(s.str.jsonDecode(), expSeries);
      assertSeriesEqual(s.str.jsonDecode(dtype), expSeries);
    }
    {
      const dtype = pl.Struct([
        new pl.Field("a", pl.Int64),
        new pl.Field("b", pl.Bool),
      ]);
      const s = pl.Series("json", [
        '{"a":1, "b": true}',
        '{"a": null, "b": null }',
        '{"a":2, "b": false}',
      ]);
      assertSeriesEqual(
        s.str.jsonDecode().as("json"),
        expected.getColumn("json"),
      );
      assertSeriesEqual(
        s.str.jsonDecode(dtype).as("json"),
        expected.getColumn("json"),
      );
    }
    {
      const s = pl.Series("col_a", [], pl.Utf8);
      const exp = pl.Series("col_a", []).cast(pl.List(pl.Int64));
      const dtype = pl.List(pl.Int64);
      assertSeriesEqual(s.str.jsonDecode(dtype).as("col_a"), exp);
    }
  });
  test("jsonPathMatch", () => {
    const df = pl.DataFrame({
      data: [
        `{"os": "linux",   "arch": "debian"}`,
        `{"os": "mac",     "arch": "sierra"}`,
        `{"os": "windows", "arch": "11"}`,
      ],
    });
    const expected = pl.DataFrame({
      os: ["linux", "mac", "windows"],
    });
    const seriesActual = df
      .getColumn("data")
      .str.jsonPathMatch("$.os")
      .rename("os")
      .toFrame();
    const actual = df.select(col("data").str.jsonPathMatch("$.os").as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("lengths", () => {
    const df = pl.DataFrame({ os: ["kali", "debian", "ubuntu"] });
    const expected = pl.DataFrame({
      lengths: [4, 6, 6],
    });
    const seriesActual = df
      .getColumn("os")
      .str.lengths()
      .rename("lengths")
      .toFrame();
    const actual = df.select(col("os").str.lengths().as("lengths"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("str.replace", () => {
    const df = pl.DataFrame({
      os: ["kali-linux", "debian-linux", null, "mac-sierra"],
    });
    const expected = pl.DataFrame({
      os: ["kali:linux", "debian:linux", null, "mac:sierra"],
    });
    const seriesActual = df
      .getColumn("os")
      .str.replace("-", ":")
      .rename("os")
      .toFrame();
    const actual = df.select(col("os").str.replace("-", ":").as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("str.replace:Expr1", () => {
    const df = pl.DataFrame({
      os: ["kali-linux", "debian-linux", null, "mac-sierra"],
      val: ["windows", "acorn", "atari", null],
    });
    const expected = pl.DataFrame({
      os: ["kali-windows", "debian-acorn", null, "mac-sierra"],
    });
    const actual = df.select(
      col("os").str.replace("linux", col("val")).as("os"),
    );
    assertFrameEqual(actual, expected);
  });
  test("str.replace:Expr2", () => {
    const df = pl.DataFrame({
      cost: ["#12.34", "#56.78"],
      text: ["123abc", "abc456"],
    });
    const expected = pl.DataFrame({
      expr: ["123#12.34", "#56.78456"],
    });
    const actual = df.select(
      col("text").str.replace("abc", pl.col("cost")).alias("expr"),
    );
    assertFrameEqual(actual, expected);
  });
  test("str.replaceAll", () => {
    const df = pl.DataFrame({
      os: [
        "kali-linux-2021.3a",
        "debian-linux-stable",
        "ubuntu-linux-16.04",
        "mac-sierra-10.12.1",
      ],
    });
    const expected = pl.DataFrame({
      os: [
        "kali:linux:2021.3a",
        "debian:linux:stable",
        "ubuntu:linux:16.04",
        "mac:sierra:10.12.1",
      ],
    });
    const seriesActual = df
      .getColumn("os")
      .str.replaceAll("-", ":")
      .rename("os")
      .toFrame();
    const actual = df.select(col("os").str.replaceAll("-", ":").as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("str.replaceAll:Expr", () => {
    const df = pl.DataFrame({
      os: [
        "kali-linux-2021.3a",
        null,
        "ubuntu-linux-16.04",
        "mac-sierra-10.12.1",
      ],
      val: [":", ":", null, "_"],
    });
    const expected = pl.DataFrame({
      os: [
        "kali:linux:2021.3a",
        null,
        "ubuntu-linux-16.04",
        "mac_sierra_10.12.1",
      ],
    });
    const actual = df.select(
      col("os").str.replaceAll("-", col("val")).as("os"),
    );
    assertFrameEqual(actual, expected);
  });
  test("struct:field", () => {
    const df = pl.DataFrame({
      objs: [
        { a: 1, b: 2.0, c: "abc" },
        { a: 10, b: 20.0, c: "def" },
      ],
    });
    const expected = pl.DataFrame({
      b: [2.0, 20.0],
      last: ["abc", "def"],
    });
    const actual = df.select(
      col("objs").struct.field("b"),
      col("objs").struct.field("c").as("last"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("struct:nth", () => {
    const df = pl.DataFrame({
      objs: [
        { a: 1, b: 2.0, c: "abc" },
        { a: 10, b: 20.0, c: "def" },
      ],
    });
    const expected = pl.DataFrame({
      b: [2.0, 20.0],
      last: ["abc", "def"],
    });
    const actual = df.select(
      col("objs").struct.nth(1),
      col("objs").struct.nth(2).as("last"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("struct:renameFields", () => {
    const actual = pl
      .DataFrame({
        objs: [
          { a: 1, b: 2.0, c: "abc" },
          { a: 10, b: 20.0, c: "def" },
        ],
      })
      .select(col("objs").struct.renameFields(["a", "b", "c"]));
    const expected = pl.DataFrame({
      objs: [
        { a: 1, b: 2.0, c: "abc" },
        { a: 10, b: 20.0, c: "def" },
      ],
    });
    assertFrameStrictEqual(actual, expected);
  });
  test("struct:withFields", () => {
    const df = pl.DataFrame({
      objs: [
        { a: 1, b: 2.0, c: "abc" },
        { a: 10, b: 20.0, c: "def" },
      ],
      more: ["text1", "text2"],
      final: [100, null],
    });
    const expected = pl.DataFrame({
      objs: [
        { a: 1, b: 2.0, c: "abc", d: null, e: "text" },
        { a: 10, b: 20.0, c: "def", d: null, e: "text" },
      ],
      new: [
        { a: 1, b: 2.0, c: "abc", more: "text1", final: 100 },
        { a: 10, b: 20.0, c: "def", more: "text2", final: null },
      ],
    });
    const actual = df.select(
      col("objs").struct.withFields([
        pl.lit(null).alias("d"),
        pl.lit("text").alias("e"),
      ]),
      col("objs")
        .struct.withFields([col("more"), col("final")])
        .alias("new"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("struct:jsonEncode", () => {
    const actual = pl
      .DataFrame({
        a: [
          { a: [1, 2], b: [45] },
          { a: [9, 1, 3], b: null },
        ],
      })
      .withColumn(pl.col("a").struct.jsonEncode().alias("encoded"))
      .toRecords();

    const expected = [
      { a: { a: [1, 2], b: [45] }, encoded: '{"a":[1.0,2.0],"b":[45.0]}' },
      { a: { a: [9, 1, 3], b: null }, encoded: '{"a":[9.0,1.0,3.0],"b":null}' },
    ];
    assert.deepStrictEqual(actual, expected);
  });
  test("expr.replace", () => {
    const df = pl.DataFrame({ a: [1, 2, 2, 3], b: ["a", "b", "c", "d"] });
    {
      const actual = df.withColumns(
        pl.col("a").replace(2, 100).alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: [1, 100, 100, 3],
      });
      assertFrameEqual(actual, expected);
    }
    {
      const actual = df.withColumns(
        pl
          .col("a")
          .replaceStrict([2, 3], [100, 200], -1, pl.Float64)
          .alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: [-1, 100, 100, 200],
      });
      assertFrameEqual(actual, expected);
    }
    {
      const actual = df.withColumns(
        pl.col("b").replaceStrict("a", "c", "e", pl.Utf8).alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: ["c", "e", "e", "e"],
      });
      assertFrameEqual(actual, expected);
    }
    {
      const actual = df.withColumns(
        pl
          .col("b")
          .replaceStrict(["a", "b"], ["c", "d"], "e", pl.Utf8)
          .alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: ["c", "d", "e", "e"],
      });
      assertFrameEqual(actual, expected);
    }
    const mapping = { 2: 100, 3: 200 };
    {
      const actual = df.withColumns(
        pl
          .col("a")
          .replaceStrict({ old: mapping, default_: -1, returnDtype: pl.Int64 })
          .alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: [-1, 100, 100, 200],
      });
      assertFrameEqual(actual, expected);
    }
    {
      const actual = df.withColumns(
        pl.col("a").replace({ old: mapping }).alias("replaced"),
      );
      const expected = pl.DataFrame({
        a: [1, 2, 2, 3],
        b: ["a", "b", "c", "d"],
        replaced: [1, 100, 100, 200],
      });
      assertFrameEqual(actual, expected);
    }
  });
  test("slice", () => {
    const df = pl.DataFrame({
      os: ["linux-kali", "linux-debian", "windows-vista"],
    });
    const expected = pl.DataFrame({
      first5: ["linux", "linux", "windo"],
    });
    const seriesActual = df
      .getColumn("os")
      .str.slice(0, 5)
      .rename("first5")
      .toFrame();
    const actual = df.select(col("os").str.slice(0, 5).as("first5"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("truncate/dateime", () => {
    const df = pl.DataFrame([
      pl.Series("datetime", [
        new Date(Date.parse("2020-01-01T01:32:00.002+00:00")),
        new Date(Date.parse("2020-01-01T02:02:01.030+00:00")),
        new Date(Date.parse("2020-01-01T04:42:20.001+00:00")),
      ]),
    ]);
    const actual = df
      .select(pl.col("datetime").dt.truncate("1h").dt.minute().alias("1hr"))
      .toSeries();
    const expected = pl.Series("1hr", [0, 0, 0], pl.Int8);
    assertSeriesStrictEqual(actual, expected);
  });
  test("round/dateime", () => {
    const df = pl.DataFrame([
      pl.Series("datetime", [
        new Date(Date.parse("2020-01-01T01:30:00.002+00:00")),
        new Date(Date.parse("2020-01-01T02:02:01.030+00:00")),
        new Date(Date.parse("2020-01-01T04:42:20.001+00:00")),
      ]),
    ]);
    const actual = df
      .select(pl.col("datetime").dt.round("1h").dt.minute().alias("1hr"))
      .toSeries();
    const expected = pl.Series("1hr", [0, 0, 0], pl.Int8);
    assertSeriesStrictEqual(actual, expected);
  });
  test("strptime", () => {
    const df = pl.DataFrame({
      timestamp: [
        "2020-01-01T01:22:00.002+00:00",
        "2020-02-01T01:02:01.030+00:00",
        "2021-11-01T01:02:20.001+00:00",
      ],
    });
    const expected = pl.DataFrame([
      pl.Series("datetime", [
        new Date(Date.parse("2020-01-01T01:22:00.002+00:00")),
        new Date(Date.parse("2020-02-01T01:02:01.030+00:00")),
        new Date(Date.parse("2021-11-01T01:02:20.001+00:00")),
      ]),
      pl.Series(
        "date",
        [
          new Date(Date.parse("2020-01-01T01:22:00.002+00:00")),
          new Date(Date.parse("2020-02-01T01:02:01.030+00:00")),
          new Date(Date.parse("2021-11-01T01:02:20.001+00:00")),
        ],
        pl.Date,
      ),
    ]);

    const datetimeSeries = df
      .getColumn("timestamp")
      .str.strptime(pl.Datetime, "%FT%T%.3f")
      .rename("datetime");
    const dateSeries = df
      .getColumn("timestamp")
      .str.strptime(pl.Date, "%FT%T%.3f%:z")
      .rename("date");

    const actualFromSeries = pl.DataFrame([datetimeSeries, dateSeries]);

    const actual = df.select(
      col("timestamp")
        .str.strptime(pl.Datetime("ms"), "%FT%T%.3f")
        .as("datetime"),
      col("timestamp").str.strptime(pl.Date, "%FT%T%.3f%:z").as("date"),
    );

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("strptime keeps the time unit and time zone of the Datetime", () => {
    const fmt = "%Y-%m-%d %H:%M:%S";
    const s = pl.Series("t", [
      "2024-01-02 03:04:05",
      "1969-12-31 23:59:59",
      null,
    ]);
    const cases: [any, string, (number | null)[]][] = [
      [pl.Datetime("ms"), "Datetime(ms,)", [1704164645000, -1000, null]],
      [pl.Datetime(), "Datetime(ms,)", [1704164645000, -1000, null]],
      [pl.Datetime("us"), "Datetime(us,)", [1704164645000000, -1000000, null]],
      [
        pl.Datetime("ns"),
        "Datetime(ns,)",
        [1704164645000000000, -1000000000, null],
      ],
      [
        pl.Datetime("ms", "UTC"),
        "Datetime(ms,UTC)",
        [1704164645000, -1000, null],
      ],
      [
        pl.Datetime("us", "Europe/Amsterdam"),
        "Datetime(us,Europe/Amsterdam)",
        [1704161045000000, -3601000000, null],
      ],
      // the bare factory infers the unit from the format
      [pl.Datetime, "Datetime(us,)", [1704164645000000, -1000000, null]],
    ];
    for (const [dtype, expected, values] of cases) {
      const fromSeries = s.str.strptime(dtype, fmt);
      const fromExpr = s
        .toFrame()
        .select(col("t").str.strptime(dtype, fmt))
        .getColumn("t");
      for (const out of [fromSeries, fromExpr]) {
        assert.strictEqual(String(out.dtype), `DataType(${expected})`);
        assert.deepStrictEqual(out.cast(pl.Int64).toArray(), values);
      }
    }
    // the requested unit wins over the format, so microseconds are cut to ms
    assert.deepStrictEqual(
      pl
        .Series(["2024-01-02 03:04:05.123456"])
        .str.strptime(pl.Datetime("ms"), `${fmt}%.6f`)
        .cast(pl.Int64)
        .toArray(),
      [1704164645123],
    );
    assert.throws(
      () => s.str.strptime(pl.Datetime("ms", "Mars/Olympus"), fmt),
      /unable to parse time zone/,
    );
    assert.throws(
      () => col("t").str.strptime(pl.Datetime("ms", "Mars/Olympus"), fmt),
      /unable to parse time zone/,
    );
    assert.throws(
      () => s.str.strptime(pl.Datetime("s" as any), fmt),
      /`timeUnit` must be one of/,
    );
  });
  test("toLowercase", () => {
    const df = pl.DataFrame({
      os: ["Kali-Linux", "Debian-Linux", "Ubuntu-Linux", "Mac-Sierra"],
    });
    const expected = pl.DataFrame({
      os: ["kali-linux", "debian-linux", "ubuntu-linux", "mac-sierra"],
    });
    const seriesActual = df
      .getColumn("os")
      .str.toLowerCase()
      .rename("os")
      .toFrame();
    const actual = df.select(col("os").str.toLowerCase().as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("toUpperCase", () => {
    const df = pl.DataFrame({
      os: ["Kali-Linux", "Debian-Linux", "Ubuntu-Linux", "Mac-Sierra"],
    });
    const expected = pl.DataFrame({
      os: ["KALI-LINUX", "DEBIAN-LINUX", "UBUNTU-LINUX", "MAC-SIERRA"],
    });
    const seriesActual = df
      .getColumn("os")
      .str.toUpperCase()
      .rename("os")
      .toFrame();
    const actual = df.select(col("os").str.toUpperCase().as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("rstrip", () => {
    const df = pl.DataFrame({
      os: [
        "Kali-Linux    ",
        "Debian-Linux    ",
        "Ubuntu-Linux    ",
        "Mac-Sierra",
      ],
    });
    const expected = pl.DataFrame({
      os: ["Kali-Linux", "Debian-Linux", "Ubuntu-Linux", "Mac-Sierra"],
    });
    const seriesActual = df.getColumn("os").str.rstrip().rename("os").toFrame();
    const actual = df.select(col("os").str.rstrip().as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("lstrip", () => {
    const df = pl.DataFrame({
      os: [
        "    Kali-Linux",
        "       Debian-Linux",
        "  Ubuntu-Linux",
        "Mac-Sierra",
      ],
    });
    const expected = pl.DataFrame({
      os: ["Kali-Linux", "Debian-Linux", "Ubuntu-Linux", "Mac-Sierra"],
    });
    const seriesActual = df.getColumn("os").str.lstrip().rename("os").toFrame();
    const actual = df.select(col("os").str.lstrip().as("os"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });

  test("stripChars:Expr", () => {
    const df = pl.DataFrame({
      os: [
        "#Kali-Linux###",
        "$$$Debian-Linux$",
        null,
        "Ubuntu-Linux    ",
        "  Mac-Sierra",
      ],
      chars: ["#", "$", " ", " ", null],
    });
    const expected = pl.DataFrame({
      os: ["Kali-Linux", "Debian-Linux", null, "Ubuntu-Linux", "Mac-Sierra"],
    });
    const actual = df.select(col("os").str.stripChars(col("chars")).as("os"));
    assertFrameEqual(actual, expected);
  });
  test("stripCharsStart:Expr", () => {
    const df = pl.DataFrame({
      os: [
        "#Kali-Linux###",
        "$$$Debian-Linux$",
        null,
        " Ubuntu-Linux ",
        "Mac-Sierra",
      ],
      chars: ["#", "$", " ", null, "Mac-"],
    });
    const expected = pl.DataFrame({
      os: ["Kali-Linux###", "Debian-Linux$", null, "Ubuntu-Linux ", "Sierra"],
    });
    const actual = df.select(
      col("os").str.stripCharsStart(col("chars")).as("os"),
    );
    assertFrameEqual(actual, expected);
  });
  test("stripCharsEnd:Expr", () => {
    const df = pl.DataFrame({
      os: [
        "#Kali-Linux###",
        "$$$Debian-Linux$",
        null,
        "Ubuntu-Linux    ",
        "  Mac-Sierra",
      ],
      chars: ["#", "$", " ", null, "-Sierra"],
    });
    const expected = pl.DataFrame({
      os: ["#Kali-Linux", "$$$Debian-Linux", null, "Ubuntu-Linux", "  Mac"],
    });
    const actual = df.select(
      col("os").str.stripCharsEnd(col("chars")).as("os"),
    );
    assertFrameEqual(actual, expected);
  });

  test("padStart", () => {
    const df = pl.DataFrame({
      foo: ["a", "b", "cow", "longer"],
    });
    const expected = pl.DataFrame({
      foo: ["__a", "__b", "cow", "longer"],
    });
    const seriesActual = df
      .getColumn("foo")
      .str.padStart(3, "_")
      .rename("foo")
      .toFrame();
    const actual = df.select(col("foo").str.padStart(3, "_").as("foo"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("padEnd", () => {
    const df = pl.DataFrame({
      foo: ["a", "b", "cow", "longer"],
    });
    const expected = pl.DataFrame({
      foo: ["a__", "b__", "cow", "longer"],
    });
    const seriesActual = df
      .getColumn("foo")
      .str.padEnd(3, "_")
      .rename("foo")
      .toFrame();
    const actual = df.select(col("foo").str.padEnd(3, "_").as("foo"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("zFill", () => {
    const df = pl.DataFrame({
      foo: ["a", "b", "cow", "longer"],
    });
    const expected = pl.DataFrame({
      foo: ["00a", "00b", "cow", "longer"],
    });
    const seriesActual = df
      .getColumn("foo")
      .str.zFill(3)
      .rename("foo")
      .toFrame();
    const actual = df.select(col("foo").str.zFill(3).as("foo"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("hex encode", () => {
    const df = pl.DataFrame({
      original: ["foo", "bar", null],
    });
    const expected = pl.DataFrame({
      encoded: ["666f6f", "626172", null],
    });
    const seriesActual = df
      .getColumn("original")
      .str.encode("hex")
      .rename("encoded")
      .toFrame();
    const actual = df.select(col("original").str.encode("hex").as("encoded"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("hex decode", () => {
    const df = pl.DataFrame({
      encoded: ["666f6f", "626172", null],
    });
    const expected = pl.DataFrame({
      decoded: ["foo", "bar", null],
    });
    const seriesActual = df
      .getColumn("encoded")
      .str.decode("hex")
      .rename("decoded")
      .toFrame();
    const actual = df.select(col("encoded").str.decode("hex").as("decoded"));
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("hex decode strict", () => {
    const df = pl.DataFrame({
      encoded: ["666f6f", "626172", "not a hex", null],
    });

    const fn = () =>
      df.select(
        col("encoded")
          .str.decode({ encoding: "hex", strict: true })
          .as("decoded"),
      );
    assert.throws(fn);
  });

  test("encode base64", () => {
    const df = pl.DataFrame({
      original: ["foo", "bar", null],
    });
    const expected = pl.DataFrame({
      encoded: ["Zm9v", "YmFy", null],
    });
    const seriesActual = df
      .getColumn("original")
      .str.encode("base64")
      .rename("encoded")
      .toFrame();
    const actual = df.select(
      col("original").str.encode("base64").as("encoded"),
    );
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("base64 decode", () => {
    const df = pl.DataFrame({
      encoded: ["Zm9v", "YmFy", null],
    });
    const expected = pl.DataFrame({
      decoded: ["foo", "bar", null],
    });
    const seriesActual = df
      .getColumn("encoded")
      .str.decode("base64")
      .rename("decoded")
      .toFrame();
    const actual = df.select(
      col("encoded").str.decode("base64", false).as("decoded"),
    );
    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("base64 decode strict", () => {
    const df = pl.DataFrame({
      encoded: ["not a base64"],
    });

    const fn = () =>
      df.select(
        col("encoded")
          .str.decode({ encoding: "base64", strict: true })
          .as("decoded"),
      );
    assert.throws(fn);
  });
});
describe("expr.lst", () => {
  test("argMax", () => {
    const s0 = pl.Series("a", [[1, 2, 3]]);
    let _actual = s0.list.argMax();
    let _expected = pl.Series("a", [2]);
    _actual = s0.list.argMin();
    _expected = pl.Series("a", [0]);
  });
  test("contains", () => {
    const s0 = pl.Series("a", [[1, 2]]);
    const _actual = s0.list.contains(1);
    const _expected = pl.Series("a", [true]);
  });
  test("concat", () => {
    const s0 = pl.Series("a", [[1, 2]]);
    const s1 = pl.Series("b", [[3, 4, 5]]);
    let expected = pl.Series("a", [
      [1, 2],
      [3, 4, 5],
    ]);
    const out = s0.concat(s1);
    assert.ok(out.seriesEqual(expected));
    const df = pl.DataFrame([s0, s1]);
    expected = pl.Series("a", [[1, 2, 3, 4, 5]]);
    assert.ok(
      df
        .select(pl.concatList(["a", "b"]).alias("a"))
        .getColumn("a")
        .seriesEqual(expected),
    );
    assert.ok(
      df
        .select(pl.col("a").list.concat("b").alias("a"))
        .getColumn("a")
        .seriesEqual(expected),
    );
    assert.ok(
      df
        .select(pl.col("a").list.concat(["b"]).alias("a"))
        .getColumn("a")
        .seriesEqual(expected),
    );
  });
  test("list.concat series", () => {
    const s0 = pl.Series("a", [[1, 2], [3]]);
    const s1 = pl.Series("a", [
      [10, 20],
      [30, 40],
    ]);
    const expected = pl.Series("a", [
      [1, 2, 10, 20],
      [3, 30, 40],
    ]);
    const actual = s0.list.concat(s1);
    assertSeriesStrictEqual(actual, expected);
  });
  test("diff", () => {
    const s0 = pl.Series("a", [[1, 2, 3]]);
    const _actual = s0.list.diff();
    const _expected = pl.Series("a", [null, 1, 1]);
  });
  test("get", () => {
    const df = pl.DataFrame({ a: [[1, 10, 11], [2, 10, 12], [1]] });
    const expected = pl.DataFrame({ get: [11, 12, null] });
    const actual = df.select(col("a").list.get(2).as("get"));
    const actualFromSeries = df
      .getColumn("a")
      .list.get(2)
      .rename("get")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("get with expr", () => {
    const df = pl.DataFrame({ a: [[1, 10, 11], [2, 10, 12], [1]] });
    const expected = pl.DataFrame({ get: [11, 12, null] });
    const actual = df.select(col("a").list.get(lit(2)).as("get"));
    const actualFromSeries = df
      .getColumn("a")
      .list.get(2)
      .rename("get")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("eval", () => {
    const s0 = pl.Series("a", [[3, 5, 6]]);
    const _actual = s0.list.eval(pl.element().rank());
    const _expected = pl.Series("a", [1, 2, 3]);
  });
  test("first", () => {
    const df = pl.DataFrame({
      a: [
        [1, 10],
        [2, 10],
      ],
    });
    const expected = pl.DataFrame({ first: [1, 2] });
    const actual = df.select(col("a").list.first().as("first"));
    const actualFromSeries = df
      .getColumn("a")
      .list.first()
      .rename("first")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("head", () => {
    const s0 = pl.Series("a", [[3, 5, 6, 7, 8]]);
    let _actual = s0.list.head(1);
    let _expected = pl.Series("a", [[3]]);
    _actual = s0.list.head();
    _expected = pl.Series("a", [3, 5, 6, 7, 8]);
  });
  test("tail", () => {
    const s0 = pl.Series("a", [[3, 5, 6, 7, 8]]);
    let _actual = s0.list.tail(1);
    let _expected = pl.Series("a", [[8]]);
    _actual = s0.list.tail();
    _expected = pl.Series("a", [3, 5, 6, 7, 8]);
  });
  test("shift", () => {
    const s0 = pl.Series("a", [[3, 5, 6]]);
    const _actual = s0.list.shift(-1);
    const _expected = pl.Series("a", [5, 6, null]);
  });
  test("join", () => {
    const df = pl.DataFrame({ a: [["ab", "cd"], ["e", "fg"], ["h"]] });
    const expected = pl.DataFrame({ joinedString: ["ab,cd", "e,fg", "h"] });
    const actual = df.select(col("a").list.join().as("joinedString"));
    const actualFromSeries = df
      .getColumn("a")
      .list.join()
      .rename("joinedString")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("join:separator", () => {
    const df = pl.DataFrame({ a: [["ab", "cd"], ["e", "fg"], ["h"]] });
    const expected = pl.DataFrame({ joinedString: ["ab|cd", "e|fg", "h"] });
    const actual = df.select(col("a").list.join("|").as("joinedString"));
    const actualFromSeries = df
      .getColumn("a")
      .list.join("|")
      .rename("joinedString")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });

  test("last", () => {
    const df = pl.DataFrame({
      a: [
        [1, 10],
        [2, 12],
      ],
    });
    const expected = pl.DataFrame({ last: [10, 12] });
    const actual = df.select(col("a").list.last().as("last"));
    const actualFromSeries = df
      .getColumn("a")
      .list.last()
      .rename("last")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("lengths", () => {
    const df = pl.DataFrame({ a: [[1], [2, 12], []] });
    const expected = pl.DataFrame({ lengths: [1, 2, 0] });
    const actual = df.select(col("a").list.lengths().as("lengths"));
    const actualFromSeries = df
      .getColumn("a")
      .list.lengths()
      .rename("lengths")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("max", () => {
    const df = pl.DataFrame({
      a: [
        [1, -2],
        [2, 12, 1],
        [0, 1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({ max: [1, 12, 5] });
    const actual = df.select(col("a").list.max().as("max"));
    const actualFromSeries = df
      .getColumn("a")
      .list.max()
      .rename("max")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("mean", () => {
    const df = pl.DataFrame({
      a: [
        [1, -1],
        [2, 2, 8],
        [1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({ mean: [0, 4, 2] });
    const actual = df.select(col("a").list.mean().as("mean"));
    const actualFromSeries = df
      .getColumn("a")
      .list.mean()
      .rename("mean")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("min", () => {
    const df = pl.DataFrame({
      a: [
        [1, -2],
        [2, 12, 1],
        [0, 1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({ min: [-2, 1, 0] });
    const actual = df.select(col("a").list.min().as("min"));
    const actualFromSeries = df
      .getColumn("a")
      .list.min()
      .rename("min")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("reverse", () => {
    const df = pl.DataFrame({
      a: [
        [1, 2],
        [2, 0, 1],
        [0, 1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({
      reverse: [
        [2, 1],
        [1, 0, 2],
        [1, 5, 1, 1, 0],
      ],
    });
    const actual = df.select(col("a").list.reverse().as("reverse"));
    const actualFromSeries = df
      .getColumn("a")
      .list.reverse()
      .rename("reverse")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("sort", () => {
    const df = pl.DataFrame({
      a: [
        [1, 2, 1],
        [2, 0, 1],
        [0, 1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({
      sort: [
        [1, 1, 2],
        [0, 1, 2],
        [0, 1, 1, 1, 5],
      ],
      "sort:reverse": [
        [2, 1, 1],
        [2, 1, 0],
        [5, 1, 1, 1, 0],
      ],
    });
    const actual = df.select(
      col("a").list.sort().as("sort"),
      col("a").list.sort({ descending: true }).as("sort:reverse"),
    );
    const sortSeries = df.getColumn("a").list.sort().rename("sort");
    const sortReverseSeries = df
      .getColumn("a")
      .list.sort({ descending: true })
      .rename("sort:reverse");

    const actualFromSeries = pl.DataFrame([sortSeries, sortReverseSeries]);
    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
    assertFrameEqual(actualFromSeries, actual);
  });
  test("sum", () => {
    const df = pl.DataFrame({
      a: [
        [1, 2],
        [2, 0, 1],
        [0, 1, 1, 5, 1],
      ],
    });
    const expected = pl.DataFrame({ sum: [3, 3, 8] });
    const actual = df.select(col("a").list.sum().as("sum"));
    const actualFromSeries = df
      .getColumn("a")
      .list.sum()
      .rename("sum")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
    assertFrameEqual(actualFromSeries, actual);
  });
  test("unique", () => {
    const df = pl.DataFrame({
      a: [
        [1, 2, 1],
        [2, 0, 1],
        [5, 5, 5, 5],
      ],
    });
    const expected = pl.DataFrame({ unique: [[1, 2], [0, 1, 2], [5]] });
    const actual = df.select(col("a").list.unique().list.sort().as("unique"));
    const actualFromSeries = df
      .getColumn("a")
      .list.unique()
      .list.sort()
      .rename("unique")
      .toFrame();

    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
    assertFrameEqual(actualFromSeries, actual);
  });
});
describe("expr.dt", () => {
  test("day", () => {
    const dt = new Date(Date.parse("08 Jan 84 01:10:30 UTC"));
    const df = pl.DataFrame([pl.Series("date_col", [dt], pl.Datetime)]);
    const expected = pl.DataFrame({
      millisecond: pl.Series("", [0.0], pl.UInt32),
      second: pl.Series("", [30], pl.UInt32),
      minute: pl.Series("", [10], pl.UInt32),
      hour: pl.Series("", [1], pl.UInt32),
      day: pl.Series("", [8], pl.UInt32),
      ordinalDay: pl.Series("", [8], pl.UInt32),
      weekday: pl.Series("", [7], pl.UInt32),
      week: pl.Series("", [1], pl.UInt32),
      month: pl.Series("", [1], pl.UInt32),
      year: pl.Series("", [1984], pl.Int32),
      tz: pl.Series("", [dt], pl.Datetime("ms", "Europe/Amsterdam")),
      tzReplace: pl.Series("", [dt], pl.Datetime("ms", "Europe/London")),
    });
    const dtCol = col("date_col").dt;
    const dtSeries = df.getColumn("date_col").dt;
    const actual = df.select(
      dtCol.nanosecond().as("millisecond"),
      dtCol.second().as("second"),
      dtCol.minute().as("minute"),
      dtCol.hour().as("hour"),
      dtCol.day().as("day"),
      dtCol.ordinalDay().as("ordinalDay"),
      dtCol.weekday().as("weekday"),
      dtCol.week().as("week"),
      dtCol.month().as("month"),
      dtCol.year().as("year"),
      dtCol.convertTimeZone("Europe/Amsterdam").as("tz"),
      dtCol.replaceTimeZone("Europe/London").as("tzReplace"),
    );

    const actualFromSeries = pl.DataFrame([
      dtSeries.nanosecond().rename("millisecond"),
      dtSeries.second().rename("second"),
      dtSeries.minute().rename("minute"),
      dtSeries.hour().rename("hour"),
      dtSeries.day().rename("day"),
      dtSeries.ordinalDay().rename("ordinalDay"),
      dtSeries.weekday().rename("weekday"),
      dtSeries.week().rename("week"),
      dtSeries.month().rename("month"),
      dtSeries.year().rename("year"),
      dtSeries.convertTimeZone("Europe/Amsterdam").rename("tz"),
      dtSeries.replaceTimeZone("Europe/London").rename("tzReplace"),
    ]);
    assertFrameEqual(actual, expected);
    assertFrameEqual(actualFromSeries, expected);
  });
  test("strftime", () => {
    const dates = [
      new Date(Date.parse("2021-03-01T00:00:00.000Z")),
      new Date(Date.parse("2022-07-15T12:30:00.000Z")),
    ];
    const df = pl.DataFrame([pl.Series("date_col", dates, pl.Datetime)]);
    const expected = pl.Series("formatted", ["2021-03-01", "2022-07-15"]);
    const actual = df
      .select(col("date_col").dt.strftime("%Y-%m-%d").alias("formatted"))
      .toSeries();
    const actualFromSeries = df
      .getColumn("date_col")
      .dt.strftime("%Y-%m-%d")
      .rename("formatted");
    assertSeriesStrictEqual(actual, expected);
    assertSeriesStrictEqual(actualFromSeries, expected);
  });
});
describe("expr temporal constructors", () => {
  test("date", () => {
    const df = pl.DataFrame({
      year: [2001, 2002],
      month: [1, 2],
      day: [3, 4],
    });
    const actual = df.select(pl.date("year", "month", "day"));

    assert.deepStrictEqual(actual.getColumn("date").dtype, pl.Date);
    assert.deepStrictEqual(actual.getColumn("date").cast(pl.String).toArray(), [
      "2001-01-03",
      "2002-02-04",
    ]);
  });
  test("datetime", () => {
    const df = pl.DataFrame({
      year: [2001, 2002],
      month: [1, 2],
      day: [3, 4],
      hour: [5, 6],
    });
    const actual = df
      .select(
        pl
          .datetime("year", "month", "day", "hour", { timeUnit: "ms" })
          .alias("datetime"),
      )
      .getColumn("datetime");

    assert.deepStrictEqual(actual.dtype, pl.Datetime("ms", ""));
    assert.deepStrictEqual(
      actual.dt.year().cast(pl.Int64).toArray(),
      [2001, 2002],
    );
    assert.deepStrictEqual(actual.dt.hour().cast(pl.Int64).toArray(), [5, 6]);
  });
  test("datetime options", () => {
    const actual = pl
      .select(
        pl
          .datetime(2024, 1, 2, 3, 4, 5, 6, {
            timeUnit: "us",
            timeZone: "UTC",
          })
          .alias("datetime"),
      )
      .getColumn("datetime");

    assert.deepStrictEqual(actual.dtype, pl.Datetime("us", "UTC"));
    assert.deepStrictEqual(actual.dt.hour().toArray(), [3]);
    assert.deepStrictEqual(actual.dt.minute().toArray(), [4]);
    assert.deepStrictEqual(actual.dt.second().toArray(), [5]);

    const withOptionsAsFourthArg = pl.select(
      pl.datetime(2024, 1, 2, { timeUnit: "ms" }).alias("datetime"),
    );
    assert.deepStrictEqual(
      withOptionsAsFourthArg.getColumn("datetime").dtype,
      pl.Datetime("ms", ""),
    );
  });
  test("duration", () => {
    const actual = pl
      .select(
        pl
          .duration({
            days: 1,
            minutes: 2,
            seconds: 3,
            milliseconds: 4,
            microseconds: 5,
          })
          .alias("us"),
        pl.duration({ nanoseconds: 1234 }).alias("ns"),
        pl.duration({ milliseconds: 4 }).alias("default"),
      )
      .select(
        pl.col("us").cast(pl.Int64),
        pl.col("ns").cast(pl.Int64),
        pl.col("default").cast(pl.Int64),
      );

    assert.deepStrictEqual(actual.toRecords(), [
      {
        us: 86523004005,
        ns: 1234,
        default: 4000,
      },
    ]);
  });
  test("duration from column", () => {
    const df = pl.DataFrame({ add: [1, 2] });
    const actual = df
      .select(pl.duration({ days: pl.col("add") }).alias("duration"))
      .select(pl.col("duration").cast(pl.Int64))
      .toSeries();

    assert.deepStrictEqual(actual.toArray(), [86400000000, 172800000000]);
  });
});
describe("expr metadata", () => {
  test("inspect & toString", () => {
    const expr = lit("foo");
    const expected = '"foo"';
    const actualInspect = expr[Symbol.for("nodejs.util.inspect.custom")]();
    const exprString = expr.toString();
    assert.deepStrictEqual(actualInspect, expected);
    assert.deepStrictEqual(exprString, expected);
  });

  test("toStringTag, isExpr, and toJSON", () => {
    const expr = col("foo");
    const nestedJson = JSON.parse(JSON.stringify({ expr }));
    const directJson = (expr.toJSON as any)("");

    assert.strictEqual(expr[Symbol.toStringTag](), "Expr");
    assert.strictEqual(pl.Expr.isExpr(expr), true);
    assert.strictEqual(pl.Expr.isExpr({}), false);
    assert.strictEqual(typeof expr.toJSON(), "string");
    assert.notStrictEqual(directJson, undefined);
    assert.strictEqual(typeof directJson, "object");
    assert.deepStrictEqual(nestedJson, { expr: expr.toJSON() });
  });
  test("isExpr handles throwing toStringTag access", () => {
    const badExprLike = Object.defineProperty({}, Symbol.toStringTag, {
      get() {
        throw new Error("boom");
      },
    });

    assert.strictEqual(pl.Expr.isExpr(badExprLike), false);
  });

  test("date alias getter matches dt namespace", () => {
    const df = pl.DataFrame([
      pl.Series("datetime", [
        new Date(Date.parse("2020-01-01T01:32:00.002+00:00")),
        new Date(Date.parse("2020-01-01T02:02:01.030+00:00")),
      ]),
    ]);

    const actual = df.select(pl.col("datetime").dt.minute().alias("minute"));
    const expected = pl.Series("minute", [32, 2], pl.Int8).toFrame();
    assertFrameStrictEqual(actual, expected);
  });

  test("expr serialize and deserialize round-trip", () => {
    const expr = pl.col(["foo", "bar"]).sortBy("other");
    const json = expr.serialize("json");
    const bincode = expr.serialize("bincode");

    assert.strictEqual(
      pl.Expr.deserialize(json, "json").toString(),
      expr.toString(),
    );
    assert.strictEqual(
      pl.Expr.deserialize(bincode, "bincode").toString(),
      expr.toString(),
    );
  });

  test("supported object overloads behave like positional forms", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 4],
    });

    assertFrameEqual(
      df.select(col("a").shift({ periods: 1 }).alias("shifted")),
      df.select(col("a").shift(1).alias("shifted")),
    );

    assertFrameEqual(
      df.select(col("a").tail({ length: 2 }).alias("tail")),
      df.select(col("a").tail(2).alias("tail")),
    );

    assertFrameEqual(
      df.select(
        col("a")
          .gather({ index: [0, 2] } as any)
          .alias("gathered"),
      ),
      df.select(col("a").gather([0, 2]).alias("gathered")),
    );
  });

  test("reinterpret object overload matches positional form", () => {
    const df = pl.DataFrame([pl.Series("a", [1n, 2n, 3n], pl.UInt64)]);

    const actual = df
      .select(col("a").reinterpret({ signed: false }))
      .getColumn("a");
    const expected = df.select(col("a").reinterpret(false)).getColumn("a");

    assertSeriesStrictEqual(actual, expected);
  });
});

describe("rolling", () => {
  test("rollingMax", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const expected = pl
      .Series("rolling", [null, 2, 3, 3, 2], pl.Float64)
      .toFrame();
    const actual = df.select(col("rolling").rollingMax(2));
    assertFrameEqual(actual, expected);
  });
  test("rollingMean", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const expected = pl
      .Series("rolling", [null, 1.5, 2.5, 2.5, 1.5], pl.Float64)
      .toFrame();
    const actual = df.select(col("rolling").rollingMean(2));
    assertFrameEqual(actual, expected);
  });
  test("rollingMin", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const expected = pl
      .Series("rolling", [null, 1, 2, 2, 1], pl.Float64)
      .toFrame();
    const actual = df.select(col("rolling").rollingMin(2));
    assertFrameEqual(actual, expected);
  });
  test("rollingSum", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const expected = pl
      .Series("rolling", [null, 3, 5, 5, 3], pl.Float64)
      .toFrame();
    const actual = df.select(col("rolling").rollingSum(2));
    assertFrameEqual(actual, expected);
  });
  test("rollingStd", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const expected = pl
      .Series(
        "rolling",
        [null, Math.SQRT1_2, Math.SQRT1_2, Math.SQRT1_2, Math.SQRT1_2],
        pl.Float64,
      )
      .round(10)
      .toFrame();
    assertFrameEqual(
      df.select(col("rolling").rollingStd(2).round(10)),
      expected,
    );
    assertFrameEqual(
      df.select(
        col("rolling")
          .rollingStd({ windowSize: 2, center: true, ddof: 4 })
          .round(10),
      ),
      expected,
    );
  });
  test("rollingVar", () => {
    const df = pl.Series("rolling", [1, 2, 3, 2, 1]).toFrame();
    const actual = df
      .select(
        col("rolling").rollingVar({ windowSize: 2, center: true, ddof: 4 }),
      )
      .row(1);
    assert.deepStrictEqual(actual, [0.5]);
  });
  test("rollingMedian", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3, 2, 10, 8] });
    const expected = pl.DataFrame({
      a: [1, 2, 3, 3, 2, 10, 8],
      rolling_median_a: [null, 1.5, 2.5, 3, 2.5, 6, 9],
    });
    const actual = df.withColumn(
      col("a").rollingMedian({ windowSize: 2 }).prefix("rolling_median_"),
    );
    assertFrameStrictEqual(actual, expected);
  });
  test("rollingQuantile", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3, 2, 10, 8] });
    const expected = pl.DataFrame({
      a: [1, 2, 3, 3, 2, 10, 8],
      rolling_quantile_a: [null, 2, 3, 3, 3, 10, 10],
    });
    const actual = df.withColumn(
      col("a")
        .rollingQuantile({ windowSize: 2, quantile: 0.5 })
        .prefix("rolling_quantile_"),
    );

    assertFrameStrictEqual(actual, expected);
  });
  test("rollingQuantile positional overload", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3, 2, 10, 8] });
    const expected = pl.DataFrame({ a: [null, 2, 3, 3, 3, 10, 10] });
    const actual = df.select(col("a").rollingQuantile(0.5, "nearest", 2));
    assertFrameStrictEqual(actual, expected);
  });
  test("rollingQuantile requires a window size", () => {
    assert.throws(
      () => (col("a") as any).rollingQuantile({ quantile: 0.5 }),
      /window size is required/,
    );
  });
  // SEE https://github.com/pola-rs/polars/issues/4215
  test("rollingSkew", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 3, 2, 10, 8] });
    const expected = pl.DataFrame({
      a: [1, 2, 3, 3, 2, 10, 8],
      bias_true: [null, null, null, -0.493382, -0.0, 1.097025, 0.097709],
      bias_false: [null, null, null, -0.854563, -0.0, 1.900104, 0.169238],
    });
    const actual = df.withColumns(
      col("a").cast(pl.UInt64).rollingSkew(4).round(6).as("bias_true"),
      col("a")
        .cast(pl.UInt64)
        .rollingSkew({ windowSize: 4, bias: false })
        .round(6)
        .as("bias_false"),
    );
    assertFrameStrictEqual(actual, expected);
  });
});

describe("arithmetic", () => {
  test("add/plus", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
    });
    const expected = pl.DataFrame({
      a: [2, 3, 4],
    });
    const actual = df.select(col("a").add(1));
    assertFrameEqual(actual, expected);
    const actual1 = df.select(col("a").plus(1));
    assertFrameEqual(actual1, expected);
  });
  test("sub/minus", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
    });
    const expected = pl.DataFrame({
      a: [0, 1, 2],
    });
    const actual = df.select(col("a").sub(1));
    assertFrameEqual(actual, expected);
    const actual1 = df.select(col("a").minus(1));
    assertFrameEqual(actual1, expected);
  });
  test("div/divideBy", () => {
    const df = pl.DataFrame({
      a: [2, 4, 6],
    });
    const expected = pl.DataFrame({
      a: [1, 2, 3],
    });
    const actual = df.select(col("a").div(2));
    assertFrameEqual(actual, expected);
    const actual1 = df.select(col("a").divideBy(2));
    assertFrameEqual(actual1, expected);
  });
  test("mul/multiplyBy", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
    });
    const expected = pl.DataFrame({
      a: [2, 4, 6],
    });
    const actual = df.select(col("a").mul(2));
    assertFrameEqual(actual, expected);
    const actual1 = df.select(col("a").multiplyBy(2));
    assertFrameEqual(actual1, expected);
  });
  test("rem/modulo", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
    });
    const expected = pl.DataFrame({
      a: [1, 0, 1],
    });
    const actual = df.select(col("a").rem(2));
    assertFrameEqual(actual, expected);
    const actual1 = df.select(col("a").modulo(2));
    assertFrameEqual(actual1, expected);
  });
});

describe("Round<T>", () => {
  test("ceil", () => {
    const df = pl.Series("foo", [1.1, 2.2]).as("ceil").toFrame();

    const expected = pl.DataFrame({
      ceil: [2, 3],
    });

    const seriesActual = df.getColumn("ceil").ceil().toFrame();

    const actual = df.select(col("ceil").ceil().as("ceil"));

    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });

  test("clip", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    const expected = [2, 2, 3, 4, 4];
    const exprActual = df
      .select(pl.col("a").clip(2, 4))
      .getColumn("a")
      .toArray();

    const seriesActual = pl.Series([1, 2, 3, 4, 5]).clip(2, 4).toArray();

    assert.deepStrictEqual(exprActual, expected);
    assert.deepStrictEqual(seriesActual, expected);
  });
  test("floor", () => {
    const df = pl.Series("foo", [1.1, 2.2]).as("floor").toFrame();

    const expected = pl.DataFrame({
      floor: [1, 2],
    });

    const seriesActual = df.getColumn("floor").floor().toFrame();

    const actual = df.select(col("floor").floor().as("floor"));

    assertFrameEqual(actual, expected);
    assertFrameEqual(seriesActual, expected);
  });
  test("round", () => {});
  test("round invalid dtype", () => {
    const df = pl.DataFrame({ a: ["1", "2"] });
    const seriesFn = () => df["a"].round({ decimals: 1 });
    const exprFn = () => df.select(col("a").round({ decimals: 1 }));
    assert.throws(seriesFn);
    assert.throws(exprFn);
  });
  test("clip invalid dtype", () => {
    const df = pl.DataFrame({ a: ["1", "2"] });
    const seriesFn = () => df["a"].clip({ min: 1, max: 2 });
    const exprFn = () => df.select(col("a").clip(1, 2));
    assert.throws(seriesFn);
    assert.throws(exprFn);
  });
  test("clip named", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    const actual = df
      .select(pl.col("a").clip({ min: 2, max: 4 }))
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(actual, [2, 2, 3, 4, 4]);
  });
  test("ceil", () => {
    const df = pl.Series("foo", [1.1, 2.2]).as("ceil").toFrame();
    const expected = pl.DataFrame({ ceil: [2, 3] });
    const actual = df.select(col("ceil").ceil().as("ceil"));
    assertFrameEqual(actual, expected);
  });
  test("entropy", () => {
    const df = pl.DataFrame({ a: [0.1, 0.2, 0.7] });
    const base2 = df.select(col("a").entropy(2)).getColumn("a").get(0);
    const base2Obj = df
      .select(col("a").entropy({ base: 2 }))
      .getColumn("a")
      .get(0);
    assert(Math.abs(base2 - 1.15678) < 1e-4);
    assert.strictEqual(base2, base2Obj);
    // normalize: false yields a different value than the normalized default
    // when the probabilities do not already sum to 1
    const df2 = pl.DataFrame({ a: [1.0, 2.0, 3.0] });
    const normalized = df2.select(col("a").entropy(2)).getColumn("a").get(0);
    const notNormalized = df2
      .select(col("a").entropy({ base: 2, normalize: false }))
      .getColumn("a")
      .get(0);
    assert.notStrictEqual(normalized, notNormalized);
  });
  test("pctChange", () => {
    const df = pl.DataFrame({ a: [10, 11, 12, null, 12] });
    const expected = [null, 0.1, 0.0909090909090909, 0.0, 0.0];
    const actual = df.select(col("a").pctChange()).getColumn("a").toArray();
    expected.forEach((v, i) => {
      if (v === null) {
        assert.strictEqual(actual[i], null);
      } else {
        assert(Math.abs(actual[i] - v) < 1e-6);
      }
    });
  });
  test("pctChange:n", () => {
    const df = pl.DataFrame({ a: [1, 2, 4, 8, 16] });
    const actual = df.select(col("a").pctChange(2)).getColumn("a").toArray();
    assert.deepStrictEqual(actual, [null, null, 3, 3, 3]);
  });
  test("pctChange named", () => {
    const df = pl.DataFrame({ a: [1, 2, 4, 8, 16] });
    const actual = df
      .select(col("a").pctChange({ n: 2 }))
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(actual, [null, null, 3, 3, 3]);
  });
  test("reshape", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5, 6, 7, 8, 9] });
    const actual = df
      .select(col("a").reshape([3, 3]))
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(actual, [
      [1, 2, 3],
      [4, 5, 6],
      [7, 8, 9],
    ]);
  });
  test("reshape:flat", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4] });
    const actual = df
      .select(col("a").reshape([-1]))
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(actual, [1, 2, 3, 4]);
  });
  test("shuffle", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    const actual = df.select(col("a").shuffle(1)).getColumn("a").toArray();
    const actualObj = df
      .select(col("a").shuffle({ seed: 1 }))
      .getColumn("a")
      .toArray();
    // a fixed seed is deterministic
    assert.deepStrictEqual(actual, actualObj);
    // shuffle preserves the multiset of values
    assert.deepStrictEqual([...actual].sort(), [1, 2, 3, 4, 5]);
  });
  test("shuffle:no seed", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    const actual = df.select(col("a").shuffle()).getColumn("a").toArray();
    assert.deepStrictEqual([...actual].sort(), [1, 2, 3, 4, 5]);
  });
});

describe("EWM", () => {
  test("ewmMean", () => {
    const s = pl.Series("s", [2, 5, 3]);
    const df = pl.DataFrame([s]);
    let expected = pl.DataFrame({ s, ewmMean: [2.0, 4.0, 3.428571428571429] });
    {
      const seriesActual = df.getColumn("s").ewmMean().rename("ewmMean");
      const actual = df.withColumn(col("s").ewmMean().as("ewmMean"));

      assertFrameEqual(actual, expected);
      assertSeriesEqual(seriesActual, expected.getColumn("ewmMean"));
    }
    {
      const seriesActual = df
        .getColumn("s")
        .ewmMean({ alpha: 0.5, adjust: true, ignoreNulls: true })
        .rename("ewmMean");
      const actual = df.withColumn(
        col("s")
          .ewmMean({ alpha: 0.5, adjust: true, ignoreNulls: true })
          .as("ewmMean"),
      );

      assertFrameEqual(actual, expected);
      assertSeriesEqual(seriesActual, expected.getColumn("ewmMean"));
    }
    {
      const seriesActual = df
        .getColumn("s")
        .ewmMean({ alpha: 0.5, adjust: false, ignoreNulls: true })
        .rename("ewmMean");
      const actual = df.withColumn(
        col("s")
          .ewmMean({ alpha: 0.5, adjust: false, ignoreNulls: true })
          .as("ewmMean"),
      );

      expected = pl.DataFrame({ s, ewmMean: [2.0, 3.5, 3.25] });
      assertFrameEqual(actual, expected);
      assertSeriesEqual(seriesActual, expected.getColumn("ewmMean"));
    }
    {
      const seriesActual = df
        .getColumn("s")
        .ewmMean(0.5, false, 1, true)
        .rename("ewmMean");
      const actual = df.withColumn(
        col("s").ewmMean(0.5, false, 1, true).as("ewmMean"),
      );

      assertFrameEqual(actual, expected);
      assertSeriesEqual(seriesActual, expected.getColumn("ewmMean"));
    }
    {
      const s = pl.Series("a", [2, 3, 5, 7, 4]);
      const df = pl.DataFrame([s]);

      const seriesActual = df
        .getColumn("a")
        .ewmMean({ adjust: true, minPeriods: 2, ignoreNulls: true })
        .round(5)
        .rename("ewmMean");
      const _actual = df.withColumn(
        col("a")
          .ewmMean({ adjust: true, minPeriods: 2, ignoreNulls: true })
          .round(5)
          .as("ewmMean"),
      );

      expected = pl.DataFrame({ ewmMean: [null, 2.66667, 4, 5.6, 4.77419], s });
      assertSeriesEqual(seriesActual, expected.getColumn("ewmMean"));
    }
  });

  test("ewmStd", () => {
    const s = pl.Series("s", [2, 5, 3]);
    const df = pl.DataFrame([s]);
    const expected = pl.DataFrame({ s, ewmStd: [null, 2.12132, 1.38873] });

    let seriesActual = df.getColumn("s").ewmStd().round(5).rename("ewmStd");
    let actual = df.withColumn(col("s").ewmStd().round(5).as("ewmStd"));

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmStd"));

    seriesActual = df
      .getColumn("s")
      .ewmStd({ alpha: 0.5, adjust: true, ignoreNulls: true })
      .round(5)
      .rename("ewmStd");
    actual = df.withColumn(
      col("s")
        .ewmStd({ alpha: 0.5, adjust: true, ignoreNulls: true })
        .round(5)
        .as("ewmStd"),
    );

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmStd"));

    seriesActual = df
      .getColumn("s")
      .ewmStd(0.5, true, 1, false)
      .round(5)
      .rename("ewmStd");
    actual = df.withColumn(
      col("s").ewmStd(0.5, true, 1, false).round(5).as("ewmStd"),
    );

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmStd"));
  });

  test("ewmVar", () => {
    const s = pl.Series("s", [2, 5, 3]);
    const df = pl.DataFrame([s]);
    const expected = pl.DataFrame({ s, ewmVar: [null, 4.5, 1.92857] });

    let seriesActual = df.getColumn("s").ewmVar().round(5).rename("ewmVar");
    let actual = df.withColumn(col("s").ewmVar().round(5).as("ewmVar"));

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmVar"));

    seriesActual = df
      .getColumn("s")
      .ewmVar({ alpha: 0.5, adjust: true, ignoreNulls: true })
      .round(5)
      .rename("ewmVar");
    actual = df.withColumn(
      col("s")
        .ewmVar({ alpha: 0.5, adjust: true, ignoreNulls: true })
        .round(5)
        .as("ewmVar"),
    );

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmVar"));

    seriesActual = df
      .getColumn("s")
      .ewmVar(0.5, true, 1, false)
      .round(5)
      .rename("ewmVar");
    actual = df.withColumn(
      col("s").ewmVar(0.5, true, 1, false).round(5).as("ewmVar"),
    );

    assertFrameEqual(actual, expected);
    assertSeriesEqual(seriesActual, expected.getColumn("ewmVar"));
  });
});

describe("mapBatches", () => {
  test("mapBatches", async () => {
    const lf = pl
      .DataFrame({ id: [1, 2, 3, 2] })
      .lazy()
      .select(
        col("id")
          .mapBatches((s) => s.hash(), { returnType: pl.UInt64 })
          .alias("id_hash"),
      );
    const expected = pl.DataFrame({
      id_hash: pl.Series([1, 2, 3, 2]).hash(),
    });
    const actual = await lf.collect();
    assertFrameEqual(actual, expected);
  });

  test("mapBatches streaming", async () => {
    const lf = pl
      .DataFrame({ id: [10, 20, 30] })
      .lazy()
      .select(
        col("id")
          .mapBatches((s) => s.mul(2))
          .alias("id2"),
      );
    const expected = pl.DataFrame({ id2: [20, 40, 60] });
    const actual = await lf.collect({ streaming: true });
    assertFrameEqual(actual, expected);
  });

  test("mapBatches streaming over scanCSV", async () => {
    const csvpath = path.resolve(__dirname, "./examples/datasets/foods1.csv");
    const lf = pl.scanCSV(csvpath).select(
      col("category")
        .mapBatches((s) => s.hash(), { returnType: pl.UInt64 })
        .alias("category_hash"),
    );
    // The streaming engine must produce the same result as the in-memory engine.
    const inMemory = await lf.clone().collect();
    const streaming = await lf.collect({ streaming: true });
    assertFrameEqual(streaming, inMemory);
    assert.deepStrictEqual(
      streaming.getColumn("category_hash").dtype,
      pl.UInt64,
    );
  });

  test("mapBatches javascript values", async () => {
    const lf = pl
      .DataFrame({ name: ["a", null, "c"] })
      .lazy()
      .select(
        col("name")
          .mapBatches((s) =>
            pl.Series(
              "name",
              s.toArray().map((v) => (v == null ? null : `${v}!`)),
            ),
          )
          .alias("name"),
      );
    const expected = pl.DataFrame({ name: ["a!", null, "c!"] });
    const actual = await lf.collect();
    assertFrameEqual(actual, expected);
  });

  test("mapBatches returnsScalar broadcasts a scalar", async () => {
    const lf = pl
      .DataFrame({ id: [1, 2, 3] })
      .lazy()
      .select(
        col("id"),
        col("id")
          .mapBatches((s) => s.max() + 1, {
            returnType: pl.Float64,
            returnsScalar: true,
          })
          .alias("max"),
      );
    const expected = pl.DataFrame({ id: [1, 2, 3], max: [4, 4, 4] });
    assertFrameEqual(await lf.collect(), expected);
  });

  test("mapBatches returnsScalar ignores isElementwise", async () => {
    const lf = pl
      .DataFrame({ id: [1, 2, 3] })
      .lazy()
      .select(
        col("id"),
        col("id")
          .mapBatches(() => 7, {
            returnType: pl.Int64,
            returnsScalar: true,
            isElementwise: true,
          })
          .alias("seven"),
      );
    const expected = pl.DataFrame({ id: [1, 2, 3], seven: [7, 7, 7] });
    assertFrameEqual(await lf.collect(), expected);
  });

  test("mapBatches returnsScalar in streaming", async () => {
    const lf = pl
      .DataFrame({ id: [1, 2, 3] })
      .lazy()
      .select(
        col("id"),
        col("id")
          .mapBatches((s) => s.max(), {
            returnType: pl.Float64,
            returnsScalar: true,
          })
          .alias("max"),
      );
    const expected = pl.DataFrame({ id: [1, 2, 3], max: [3, 3, 3] });
    assertFrameEqual(await lf.collect({ streaming: true }), expected);
  });

  test("mapBatches rejects a non-series return", async () => {
    const lf = pl
      .DataFrame({ id: [1] })
      .lazy()
      .select(col("id").mapBatches(() => 1 as any));
    await assert.rejects(() => lf.collect(), /is not supported for Series/);
  });
});
