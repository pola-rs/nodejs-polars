import fs from "node:fs";
import { Stream } from "node:stream";
/* eslint-disable newline-per-chained-call */
import pl from "../polars";

describe("dataframe", () => {
  const df = pl.DataFrame([
    pl.Series("foo", [1, 2, 9], pl.Int16),
    pl.Series("bar", [6, 2, 8], pl.Int16),
  ]);
  test("dtypes", () => {
    const expected = [pl.Float64, pl.String];
    const actual = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] }).dtypes;
    assert.deepStrictEqual(actual, expected);
  });
  test("height", () => {
    const expected = 3;
    const actual = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] }).height;
    assert.deepStrictEqual(actual, expected);
  });
  test("width", () => {
    const expected = 2;
    const actual = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] }).width;
    assert.deepStrictEqual(actual, expected);
  });
  test("shape", () => {
    const expected = { height: 3, width: 2 };
    const actual = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] }).shape;
    assert.deepStrictEqual(actual, expected);
  });
  test("get columns", () => {
    const expected = ["a", "b"];
    const actual = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] }).columns;
    assert.deepStrictEqual(actual, expected);
  });
  test("set columns", () => {
    const expected = ["d", "e"];
    const df = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] });
    df.columns = expected;
    assert.deepStrictEqual(df.columns, expected);
  });
  test("clone", () => {
    const expected = pl.DataFrame({ a: [1, 2, 3], b: ["a", "b", "c"] });
    const actual = expected.clone();
    assertFrameEqual(actual, expected);
  });
  test("describe", () => {
    const actual = pl
      .DataFrame({
        a: [1, 2, 3],
        b: ["a", "b", "c"],
        c: [true, true, false],
      })
      .describe()
      .withColumn(pl.col("c").round(6).as("c"));
    const expected = pl.DataFrame({
      describe: ["mean", "std", "min", "max", "median"],
      a: [2, 1, 1, 3, 2],
      b: [null, null, "a", "c", null],
      c: [0.666667, 0.57735, 0, 1, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("drop", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
      apple: ["a", "b", "c"],
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const actual = df.drop("apple");
    assertFrameEqual(actual, expected);
  });
  test("drop: array", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
      apple: ["a", "b", "c"],
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
    });
    const actual = df.drop(["apple", "ham"]);
    assertFrameEqual(actual, expected);
  });
  test("drop: ...rest", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
      apple: ["a", "b", "c"],
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
    });
    const actual = df.drop("apple", "ham");
    assertFrameEqual(actual, expected);
  });
  test("drop: strict errors on missing column", () => {
    const df = pl.DataFrame({ foo: [1, 2, 3], bar: [4, 5, 6] });
    // strict is the default: dropping a nonexistent column throws.
    assert.throws(() => df.drop("nope"));
    assert.throws(() => df.drop(["foo", "nope"]));
  });
  test("unique", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 2, 3],
      bar: [1, 2, 2, 4],
      ham: ["a", "d", "d", "c"],
    });
    let expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [1, 2, 4],
      ham: ["a", "d", "c"],
    });
    let actual = df.unique();
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique("foo", "first", true);
    assertFrameEqual(actual, expected);
    actual = df.unique("foo");
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique(["foo"]);
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique(["foo", "ham"], "first", true);
    assertFrameEqual(actual, expected);
    actual = df.unique(["foo", "ham"]);
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique(["foo", "ham"], "none", true);
    expected = pl.DataFrame({
      foo: [1, 3],
      bar: [1, 4],
      ham: ["a", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("unique:subset", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 2, 2],
      bar: [1, 2, 2, 3],
      ham: ["a", "b", "c", "c"],
    });
    let actual = df.unique({ subset: ["foo", "ham"] });
    let expected = pl.DataFrame({
      foo: [1, 2, 2],
      bar: [1, 2, 2],
      ham: ["a", "b", "c"],
    });
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique({ subset: ["ham"] });
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique({ subset: ["ham"], keep: "first", maintainOrder: true });
    assertFrameEqualIgnoringOrder(actual, expected);
    actual = df.unique({ subset: ["ham"], keep: "last" });
    expected = pl.DataFrame({
      foo: [1, 2, 2],
      bar: [1, 2, 3],
      ham: ["a", "b", "c"],
    });
    assertFrameEqualIgnoringOrder(actual, expected);
  });
  // run this test 100 times to make sure it is deterministic.
  test("unique:maintainOrder", () => {
    for (const _x of Array.from({ length: 100 })) {
      const actual = pl
        .DataFrame({
          foo: [0, 1, 2, 2, 2],
          bar: [0, 1, 2, 2, 2],
          ham: ["0", "a", "b", "b", "b"],
        })
        .unique({ maintainOrder: true });
      const expected = pl.DataFrame({
        foo: [0, 1, 2],
        bar: [0, 1, 2],
        ham: ["0", "a", "b"],
      });
      assertFrameEqual(actual, expected);
    }
  });
  // run this test 100 times to make sure it is deterministic.
  test("unique:maintainOrder:single subset", () => {
    for (const _x of Array.from({ length: 100 })) {
      const actual = pl
        .DataFrame({
          foo: [0, 1, 2, 2, 2],
          bar: [0, 1, 2, 2, 2],
          ham: ["0", "a", "b", "c", "d"],
        })
        .unique({ maintainOrder: true, subset: "foo" });
      const expected = pl.DataFrame({
        foo: [0, 1, 2],
        bar: [0, 1, 2],
        ham: ["0", "a", "b"],
      });
      assertFrameEqual(actual, expected);
    }
  });
  // run this test 100 times to make sure it is deterministic.
  test("unique:maintainOrder:multi subset", () => {
    for (const _x of Array.from({ length: 100 })) {
      const actual = pl
        .DataFrame({
          foo: [0, 1, 2, 2, 2],
          bar: [0, 1, 2, 2, 2],
          ham: ["0", "a", "b", "c", "c"],
        })
        .unique({ maintainOrder: true, subset: ["foo", "ham"] });

      const expected = pl.DataFrame({
        foo: [0, 1, 2, 2],
        bar: [0, 1, 2, 2],
        ham: ["0", "a", "b", "c"],
      });
      assertFrameEqual(actual, expected);
    }
  });
  test("unnest", () => {
    const expected = pl.DataFrame({
      int: [1, 2],
      str: ["a", "b"],
      bool: [true, null],
      list: [[1, 2], [3]],
    });
    let actual = expected.toStruct("my_struct").toFrame().unnest("my_struct");
    assertFrameEqual(actual, expected);
    actual = expected.toStruct("my_struct").toFrame().unnest("my_struct", "::");
    const expected2 = pl.DataFrame({
      "my_struct::int": [1, 2],
      "my_struct::str": ["a", "b"],
      "my_struct::bool": [true, null],
      "my_struct::list": [[1, 2], [3]],
    });
    assertFrameEqual(actual, expected2);
  });
  test("DF with nulls", () => {
    const actual = pl.DataFrame([
      { foo: 1, bar: 6.0, ham: "a" },
      { foo: null, bar: 0.5, ham: "b" },
      { foo: 3, bar: 7.0, ham: "c" },
    ]);
    const expected = pl.DataFrame({
      foo: [1, null, 3],
      bar: [6.0, 0.5, 7.0],
      ham: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("dropNulls", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
        bar: [6.0, 0.5, 7.0, 8.0],
        ham: ["a", "d", "b", "c"],
      })
      .dropNulls();
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("dropNulls subset", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
        bar: [6.0, 0.5, 7.0, 8.0],
        ham: ["a", "d", "b", "c"],
      })
      .dropNulls("foo");
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("explode", () => {
    const actual = pl
      .DataFrame({
        letters: ["c", "a"],
        nrs: [
          [1, 2],
          [1, 3],
        ],
      })
      .explode("nrs");

    const expected = pl.DataFrame({
      letters: ["c", "c", "a", "a"],
      nrs: [1, 2, 1, 3],
    });

    assertFrameEqual(actual, expected);
  });
  test("fillNull:zero", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
        bar: [6.0, 0.5, 7.0, 8.0],
        ham: ["a", "d", "b", "c"],
      })
      .fillNull("zero");
    const expected = pl.DataFrame({
      foo: [1, 0, 2, 3],
      bar: [6.0, 0.5, 7.0, 8.0],
      ham: ["a", "d", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("fillNull:one", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
        bar: [6.0, 0.5, 7.0, 8.0],
        ham: ["a", "d", "b", "c"],
      })
      .fillNull("one");
    const expected = pl.DataFrame({
      foo: [1, 1, 2, 3],
      bar: [6.0, 0.5, 7.0, 8.0],
      ham: ["a", "d", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("fillNull:value", () => {
    const actual = pl.DataFrame({ foo: [1, null, 2, 3] }).fillNull(99);
    assert.deepStrictEqual(actual.getColumn("foo").toArray(), [1, 99, 2, 3]);
  });
  test("fillNull:forward:limit", () => {
    const df = pl.DataFrame({ a: [1, null, null, null, 5] });
    // Forward-fill only one consecutive null.
    const limited = df.fillNull("forward", 1);
    assert.deepStrictEqual(limited.getColumn("a").toArray(), [
      1,
      1,
      null,
      null,
      5,
    ]);
    // No limit fills every consecutive null.
    const unlimited = df.fillNull("forward");
    assert.deepStrictEqual(unlimited.getColumn("a").toArray(), [1, 1, 1, 1, 5]);
  });
  test("fillNull:backward:limit", () => {
    const df = pl.DataFrame({ a: [1, null, null, null, 5] });
    const limited = df.fillNull("backward", 1);
    assert.deepStrictEqual(limited.getColumn("a").toArray(), [
      1,
      null,
      null,
      5,
      5,
    ]);
  });
  test("filter", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
    });
    // Filter on one condition
    let actual = df.filter(pl.col("foo").lt(3));
    let expected = pl.DataFrame({
      foo: [1, 2],
      bar: [6, 7],
      ham: ["a", "b"],
    });
    assertFrameEqual(actual, expected);

    // Filter on multiple conditions
    actual = df.filter(
      pl
        .col("foo")
        .lt(3)
        .and(pl.col("ham").eq(pl.lit("a"))),
    );
    expected = pl.DataFrame({
      foo: [1],
      bar: [6],
      ham: ["a"],
    });
    assertFrameEqual(actual, expected);
  });
  test("findIdxByName", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .findIdxByName("ham");
    const expected = 2;
    assert.deepStrictEqual(actual, expected);
  });
  test("fold:single column", () => {
    const expected = pl.Series([1, 2, 3]);
    const df = pl.DataFrame([expected]);
    const actual = df.fold((a, b) => a.concat(b));
    assertSeriesEqual(actual, expected);
  });
  it.each`
    name                     | actual                                                 | expected
    ${"fold:lessThan"}       | ${df.fold((a, b) => a.lessThan(b)).alias("foo")}       | ${pl.Series("foo", [true, false, false])}
    ${"fold:lt"}             | ${df.fold((a, b) => a.lt(b)).alias("foo")}             | ${pl.Series("foo", [true, false, false])}
    ${"fold:lessThanEquals"} | ${df.fold((a, b) => a.lessThanEquals(b)).alias("foo")} | ${pl.Series("foo", [true, true, false])}
    ${"fold:ltEq"}           | ${df.fold((a, b) => a.ltEq(b)).alias("foo")}           | ${pl.Series("foo", [true, true, false])}
    ${"fold:neq"}            | ${df.fold((a, b) => a.neq(b)).alias("foo")}            | ${pl.Series("foo", [true, false, true])}
    ${"fold:plus"}           | ${df.fold((a, b) => a.plus(b)).alias("foo")}           | ${pl.Series("foo", [7, 4, 17])}
    ${"fold:minus"}          | ${df.fold((a, b) => a.minus(b)).alias("foo")}          | ${pl.Series("foo", [-5, 0, 1])}
    ${"fold:mul"}            | ${df.fold((a, b) => a.mul(b)).alias("foo")}            | ${pl.Series("foo", [6, 4, 72])}
  `("$# $name expected matches actual", ({ expected, actual }) => {
    assertSeriesEqual(expected, actual);
  });
  test("fold:lt", () => {
    const s1 = pl.Series([1, 2, 3]);
    const s2 = pl.Series([4, 5, 6]);
    const s3 = pl.Series([7, 8, 1]);
    const df = pl.DataFrame([s1, s2, s3]);
    const expected = pl.Series("foo", [true, true, false]);
    let actual = df.fold((a, b) => a.lessThan(b)).alias("foo");
    assertSeriesEqual(actual, expected);
    actual = df.fold((a, b) => a.lt(b)).alias("foo");
    assertSeriesEqual(actual, expected);
  });
  test("frameEqual:true", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
    });
    const other = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
    });
    const actual = df.frameEqual(other);
    assert.deepStrictEqual(actual, true);
  });
  test("frameEqual:false", () => {
    const df = pl.DataFrame({
      foo: [3, 2, 22],
      baz: [0, 7, 8],
    });
    const other = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
    });
    const actual = df.frameEqual(other);
    assert.deepStrictEqual(actual, false);
  });
  test("frameEqual:nullEq:false", () => {
    const df = pl.DataFrame({
      foo: [1, 2, null],
      bar: [6, 7, 8],
    });
    const other = pl.DataFrame({
      foo: [1, 2, null],
      bar: [6, 7, 8],
    });
    const actual = df.frameEqual(other, false);
    assert.deepStrictEqual(actual, false);
  });
  test("frameEqual:nullEq:true", () => {
    const df = pl.DataFrame({
      foo: [1, 2, null],
      bar: [6, 7, 8],
    });
    const other = pl.DataFrame({
      foo: [1, 2, null],
      bar: [6, 7, 8],
    });
    const actual = df.frameEqual(other, true);
    assert.deepStrictEqual(actual, true);
  });
  test("getColumn", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .getColumn("ham");
    const expected = pl.Series("ham", ["a", "b", "c"]);
    assertSeriesEqual(actual, expected);
  });
  test("getColumns", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .getColumns();
    const expected = [
      pl.Series("foo", [1, 2, 3]),
      pl.Series("ham", ["a", "b", "c"]),
    ];
    for (const [idx, a] of actual.entries()) {
      assertSeriesEqual(a, expected[idx]);
    }
  });
  test("groupBy", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .groupBy("foo");
    assert.deepStrictEqual(actual.toString(), "GroupBy");
  });
  test("hashRows", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .hashRows();
    assert.deepStrictEqual(actual.dtype, pl.UInt64);
  });
  test.each([[1], [1, 2], [1, 2, 3], [1, 2, 3, 4]])(
    "hashRows:positional",
    (...args: any[]) => {
      const actual = pl
        .DataFrame({
          foo: [1, 2, 3],
          ham: ["a", "b", "c"],
        })
        .hashRows(...args);
      assert.deepStrictEqual(actual.dtype, pl.UInt64);
    },
  );
  test.each([
    [{ k0: 1 }],
    [{ k0: 1, k1: 2 }],
    [{ k0: 1, k1: 2, k2: 3 }],
    [{ k0: 1, k1: 2, k2: 3, k3: 4 }],
  ])("hashRows:named", (opts) => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .hashRows(opts);
    assert.deepStrictEqual(actual.dtype, pl.UInt64);
  });
  test("head", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .head(1);
    const expected = pl
      .DataFrame({
        foo: [1],
        ham: ["a"],
      })
      .head(1);
    assertFrameEqual(actual, expected);
  });
  test("hstack:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .hstack([pl.Series("apple", [10, 20, 30])]);
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
      apple: [10, 20, 30],
    });
    assertFrameEqual(actual, expected);
  });
  test("hstack:df", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .hstack(pl.DataFrame([pl.Series("apple", [10, 20, 30])]));
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
      apple: [10, 20, 30],
    });
    assertFrameEqual(actual, expected);
  });
  test("hstack:df", () => {
    const actual = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
    });
    actual.insertAtIdx(0, pl.Series("apple", [10, 20, 30]));
    const expected = pl.DataFrame({
      apple: [10, 20, 30],
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("interpolate", () => {
    const df = pl.DataFrame({
      a: [1, null, 3],
    });
    const expected = pl.DataFrame({
      a: [1, 2, 3],
    });
    const actual = df.interpolate();
    assertFrameEqual(actual, expected);
  });
  test("isDuplicated", () => {
    const df = pl.DataFrame({
      a: [1, 2, 2],
      b: [1, 2, 2],
    });
    const expected = pl.Series([false, true, true]);
    const actual = df.isDuplicated();
    assertSeriesEqual(actual, expected);
  });
  test("isEmpty", () => {
    const df = pl.DataFrame({});
    assert.deepStrictEqual(df.isEmpty(), true);
  });
  test("isUnique", () => {
    const df = pl.DataFrame({
      a: [1, 2, 2],
      b: [1, 2, 2],
    });
    const expected = pl.Series([true, false, false]);
    const actual = df.isUnique();
    assertSeriesEqual(actual, expected);
  });

  test("lazy", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6.0, 7.0, 8.0],
        ham: ["a", "b", "c"],
      })
      .lazy()
      .collectSync();

    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("limit", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        ham: ["a", "b", "c"],
      })
      .limit(1);
    const expected = pl.DataFrame({
      foo: [1],
      ham: ["a"],
    });
    assertFrameEqual(actual, expected);
  });
  test("max:axis:0", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .max();
    assert.deepStrictEqual(actual.row(0), [3, 8, "c"]);
  });
  test("max:axis:1", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 9],
        bar: [6, 2, 8],
      })
      .max(1);
    const expected = pl.Series("foo", [6, 2, 9]);
    assertSeriesEqual(actual, expected);
  });
  test("mean:axis:0", () => {
    const actual = pl
      .DataFrame({
        foo: [4, 4, 4],
        bar: [1, 1, 10],
        ham: ["a", "b", "a"],
      })
      .mean();
    assert.deepStrictEqual(actual.row(0), [4, 4, null]);
  });
  test("mean:axis:1", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 6],
        bar: [6, 2, 8],
      })
      .mean(1, "ignore");
    const expected = pl.Series("foo", [3.5, 2, 7]);
    assertSeriesEqual(actual, expected);
  });
  test("median", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .median();
    assert.deepStrictEqual(actual.row(0), [2, 7, null]);
  });
  test("unpivot", () => {
    const df = pl.DataFrame({
      id: [1],
      asset_key_1: ["123"],
      asset_key_2: ["456"],
      asset_key_3: ["abc"],
    });
    const actual = df.unpivot("id", [
      "asset_key_1",
      "asset_key_2",
      "asset_key_3",
    ]);
    const expected = pl.DataFrame({
      id: [1, 1, 1],
      variable: ["asset_key_1", "asset_key_2", "asset_key_3"],
      value: ["123", "456", "abc"],
    });
    assertFrameEqual(actual, expected);
  });
  test("unpivot renamed", () => {
    const df = pl.DataFrame({
      id: [1],
      asset_key_1: ["123"],
      asset_key_2: ["456"],
      asset_key_3: ["abc"],
    });
    const actual = df.unpivot(
      "id",
      ["asset_key_1", "asset_key_2", "asset_key_3"],
      {
        variableName: "foo",
        valueName: "bar",
      },
    );
    const expected = pl.DataFrame({
      id: [1, 1, 1],
      foo: ["asset_key_1", "asset_key_2", "asset_key_3"],
      bar: ["123", "456", "abc"],
    });
    assertFrameEqual(actual, expected);
  });
  test("min:axis:0", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .min();
    assert.deepStrictEqual(actual.row(0), [1, 6, "a"]);
  });
  test("min:axis:1", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 9],
        bar: [6, 2, 8],
      })
      .min(1);
    const expected = pl.Series("foo", [1, 2, 8]);
    assertSeriesEqual(actual, expected);
  });
  test("nChunks", () => {
    const actual = pl.DataFrame({
      foo: [1, 2, 9],
      bar: [6, 2, 8],
    });
    assert.deepStrictEqual(actual.nChunks(), 1);
  });
  test("nth", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, null],
        bar: [6, 2, 8],
        apple: [6, 2, 8],
        pizza: [null, null, 8],
      })
      .select(pl.nth(2));
    assert.deepStrictEqual(actual.columns, ["apple"]);
  });
  test("nth:multiple", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, null],
        bar: [6, 2, 8],
        apple: [6, 2, 8],
        pizza: [null, null, 8],
      })
      .select(pl.nth(2), pl.nth(3));
    assert.deepStrictEqual(actual.columns, ["apple", "pizza"]);
  });
  test("nullCount", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, null],
        bar: [6, 2, 8],
        apple: [6, 2, 8],
        pizza: [null, null, 8],
      })
      .nullCount();
    assert.deepStrictEqual(actual.row(0), [1, 0, 0, 2]);
  });
  test("quantile", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .quantile(0.5);
    assert.deepStrictEqual(actual.row(0), [2, 7, null]);
  });
  test("quantile:interpolation", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4] });
    assert.equal(df.quantile(0.5).getColumn("a").get(0), 3);
    assert.equal(df.quantile(0.5, "nearest").getColumn("a").get(0), 3);
    assert.equal(df.quantile(0.5, "lower").getColumn("a").get(0), 2);
    assert.equal(df.quantile(0.5, "higher").getColumn("a").get(0), 3);
    assert.equal(df.quantile(0.5, "linear").getColumn("a").get(0), 2.5);
    assert.equal(df.quantile(0.5, "midpoint").getColumn("a").get(0), 2.5);
  });
  test("rename", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .rename({
        foo: "foo_new",
        bar: "bar_new",
        ham: "ham_new",
      });
    assert.deepStrictEqual(actual.columns, ["foo_new", "bar_new", "ham_new"]);
  });
  test("rename:strict", () => {
    const df = pl.DataFrame({ foo: [1, 2, 3], bar: [4, 5, 6] });
    // Default strict=true errors when a source column is missing.
    assert.throws(() => df.rename({ nope: "x" }));
    // strict=false silently ignores missing source columns and applies the rest.
    const actual = df.rename({ foo: "foo_new", nope: "x" }, false);
    assert.deepStrictEqual(actual.columns, ["foo_new", "bar"]);
  });
  test("replaceAtIdx", () => {
    const actual: pl.DataFrame = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
    });
    const s = pl.Series("new_foo", [0.12, 2.0, 9.99]);
    actual.replaceAtIdx(0, s);
    assertSeriesEqual(actual.getColumn("new_foo"), s);
    assert.deepStrictEqual(actual.findIdxByName("new_foo"), 0);
  });
  test("row", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .row(1);
    assert.deepStrictEqual(actual, [2, 7, "b"]);
  });
  test("rows", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .rows();
    assert.deepStrictEqual(actual, [
      [1, 6, "a"],
      [2, 7, "b"],
      [3, 8, "c"],
    ]);
  });
  test("rows:categorical", () => {
    const actual = pl
      .DataFrame({
        foo: ["one", "two", "one", "two", "three"],
        flt: [1, 2, 1, 2, 3],
      })
      .withColumns(
        pl.col("foo").cast(pl.Categorical).alias("cat"),
        pl.col("flt").cast(pl.Int32).alias("int"),
      );

    const expected = [
      ["one", 1.0, "one", 1],
      ["two", 2.0, "two", 2],
      ["one", 1.0, "one", 1],
      ["two", 2.0, "two", 2],
      ["three", 3.0, "three", 3],
    ];

    assert.deepStrictEqual(actual.rows(), expected);
    const byType = actual.select(
      pl.col(pl.Utf8),
      pl.col(pl.Float64),
      pl.col(pl.Categorical),
      pl.col(pl.Int32),
    );
    assert.deepStrictEqual(byType.rows(), expected);
  });
  test("sample:n", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .sample(2);
    assert.deepStrictEqual(actual.height, 2);
  });
  test("sample:default", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .sample();
    assert.deepStrictEqual(actual.height, 1);
  });
  test("sample:frac", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
        ham: ["a", "b", "c", null],
      })
      .sample({ frac: 0.5 });
    assert.deepStrictEqual(actual.height, 2);
  });
  test("sample:frac", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
        ham: ["a", "b", "c", null],
      })
      .sample({ frac: 0.75 });
    assert.deepStrictEqual(actual.height, 3);
  });
  test("sample:shuffle", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] });
    // Sampling the whole frame without shuffle keeps the original order.
    const ordered = df
      .sample({ n: 10, withReplacement: false, seed: 42, shuffle: false })
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(ordered, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    // With shuffle the same rows are returned but reordered.
    const shuffled = df
      .sample({ n: 10, withReplacement: false, seed: 42, shuffle: true })
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(
      [...shuffled].sort((x, y) => x - y),
      ordered,
    );
    assert.notDeepStrictEqual(shuffled, ordered);
  });
  test("sample:shuffle:positional", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] });
    const shuffled = df
      .sample(10, undefined, false, 42, true)
      .getColumn("a")
      .toArray();
    assert.deepStrictEqual(
      [...shuffled].sort((x, y) => x - y),
      [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
    );
  });
  test("sample:invalid", () => {
    const fn = () =>
      pl
        .DataFrame({
          foo: [1, 2, 3, 1],
          bar: [6, 7, 8, 1],
          ham: ["a", "b", "c", null],
        })
        .sample({} as any);
    assert.throws(fn, TypeError);
  });
  test("select:strings", () => {
    const columns = ["ham", "foo"];
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
        ham: ["a", "b", "c", null],
      })
      .select(...columns);
    const foo = pl.Series("foo", [1, 2, 3, 1]);
    const ham = pl.Series("ham", ["a", "b", "c", null]);
    assert.deepStrictEqual(actual.width, 2);
    assertSeriesEqual(actual.getColumn("foo"), foo);
    assertSeriesEqual(actual.getColumn("ham"), ham);
  });
  test("select:expr", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
        ham: ["a", "b", "c", null],
      })
      .select(pl.col("foo"), "ham");
    const foo = pl.Series("foo", [1, 2, 3, 1]);
    const ham = pl.Series("ham", ["a", "b", "c", null]);
    assert.deepStrictEqual(actual.width, 2);
    assertSeriesEqual(actual.getColumn("foo"), foo);
    assertSeriesEqual(actual.getColumn("ham"), ham);
  });
  test("shift:pos", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .shift(1);
    const expected = pl.DataFrame({
      foo: [null, 1, 2, 3],
      bar: [null, 6, 7, 8],
    });
    assertFrameEqual(actual, expected);
  });
  test("shift:neg", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .shift(-1);
    const expected = pl.DataFrame({
      foo: [2, 3, 1, null],
      bar: [7, 8, 1, null],
    });
    assertFrameEqual(actual, expected);
  });
  test("shiftAndFill:positional", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .shiftAndFill(-1, 99);
    const expected = pl.DataFrame({
      foo: [2, 3, 1, 99],
      bar: [7, 8, 1, 99],
    });
    assertFrameEqual(actual, expected);
  });
  test("shiftAndFill:named", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .shiftAndFill({ n: -1, fillValue: 99 });
    const expected = pl.DataFrame({
      foo: [2, 3, 1, 99],
      bar: [7, 8, 1, 99],
    });
    assertFrameEqual(actual, expected);
  });
  test("shrinkToFit:inPlace", () => {
    const actual = pl.DataFrame({
      foo: [1, 2, 3, 1],
      bar: [6, 7, 8, 1],
    });
    actual.shrinkToFit(true);
    const expected = pl.DataFrame({
      foo: [1, 2, 3, 1],
      bar: [6, 7, 8, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("shrinkToFit", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .shrinkToFit();
    const expected = pl.DataFrame({
      foo: [1, 2, 3, 1],
      bar: [6, 7, 8, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("slice:positional", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .slice(0, 2);
    const expected = pl.DataFrame({
      foo: [1, 2],
      bar: [6, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("slice:named", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, 1],
        bar: [6, 7, 8, 1],
      })
      .slice({ offset: 0, length: 2 });
    const expected = pl.DataFrame({
      foo: [1, 2],
      bar: [6, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("sort:positional", () => {
    let expected = pl.DataFrame({
      foo: [2, 1, 9],
      bar: [2, 6, 8],
    });
    assertFrameEqual(df.sort("bar"), expected);
    expected = pl.DataFrame({
      foo: [9, 1, 2],
      bar: [8, 6, 2],
    });
    assertFrameEqual(df.sort("bar", true, false, false, true), expected);
  });
  test("sort:named", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3, 1, null],
      bar: [null, 6, 7, 8, 1],
    });
    let actual = df.sort({
      by: "bar",
      descending: true,
      nullsLast: true,
      maintainOrder: true,
      multithreaded: true,
    });
    let expected = pl.DataFrame({
      foo: [1, 3, 2, null, 1],
      bar: [8, 7, 6, 1, null],
    });
    assertFrameEqual(actual, expected);
    actual = df.sort({
      by: "bar",
      descending: false,
      nullsLast: false,
      maintainOrder: false,
      multithreaded: false,
    });
    expected = pl.DataFrame({
      foo: [1, null, 2, 3, 1],
      bar: [null, 1, 6, 7, 8],
    });
    assertFrameEqual(actual, expected);
  });
  test("sort:multi-args", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, -1],
        bar: [6, 7, 8, 2],
        baz: ["a", "b", "d", "A"],
      })
      .sort({
        by: [pl.col("baz"), pl.col("bar")],
      });
    const expected = pl.DataFrame({
      foo: [-1, 1, 2, 3],
      bar: [2, 6, 7, 8],
      baz: ["A", "a", "b", "d"],
    });
    assertFrameEqual(actual, expected);
  });
  test("sort:multi-args:descending", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, -1],
        bar: [null, 7, 8, 2],
        baz: ["a", "b", null, "A"],
      })
      .sort({
        by: ["baz", "bar"],
        descending: [true, true],
        nullsLast: [true, true],
        maintainOrder: true,
        multithreaded: true,
      });
    const expected = pl.DataFrame({
      foo: [2, 1, -1, 3],
      bar: [7, null, 2, 8],
      baz: ["b", "a", "A", null],
    });
    assertFrameEqual(actual, expected);
  });
  test("sort:positional:multi-column", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3, -1],
        bar: [null, 7, 8, 2],
        baz: ["a", "b", null, "A"],
      })
      .sort(["baz", "bar"], [true, true], [true, true], true, true);

    const expected = pl.DataFrame({
      foo: [2, 1, -1, 3],
      bar: [7, null, 2, 8],
      baz: ["b", "a", "A", null],
    });

    assertFrameEqual(actual, expected);
  });
  test("sort:named:undefined-nullsLast-defaults-to-false", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
      })
      .sort({ by: "foo", nullsLast: undefined });

    const expected = pl.DataFrame({
      foo: [null, 1, 2, 3],
    });

    assertFrameEqual(actual, expected);
  });
  test("sort:nullsLast:false", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
      })
      .sort({ by: "foo", nullsLast: false });
    const expected = pl.DataFrame({
      foo: [null, 1, 2, 3],
    });
    assertFrameEqual(actual, expected);
  });
  test("sort:nullsLast:true", () => {
    const actual = pl
      .DataFrame({
        foo: [1, null, 2, 3],
      })
      .sort({ by: "foo", nullsLast: true });
    const expected = pl.DataFrame({
      foo: [1, 2, 3, null],
    });
    assertFrameEqual(actual, expected);
  });
  test("std", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .std();
    const expected = pl.DataFrame([
      pl.Series("foo", [1]),
      pl.Series("bar", [1]),
      pl.Series("ham", [null], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("std:ddof", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    // sample std (ddof=1, default)
    assert.equal(
      df.std().getColumn("a").get(0),
      df.std(1).getColumn("a").get(0),
    );
    // population std (ddof=0)
    assert.equal(df.std(0).getColumn("a").get(0), Math.sqrt(2));
  });
  test("sum:axis:0", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .sum();
    assert.deepStrictEqual(actual.row(0), [6, 21, null]);
  });
  test("sum:axis:1", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 9],
        bar: [6, 2, 8],
      })
      .sum(1)
      .rename("sum");
    const expected = pl.Series("sum", [7, 4, 17]);
    assertSeriesEqual(actual, expected);
  });
  test("tail", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 9],
        bar: [6, 2, 8],
      })
      .tail(1)
      .row(0);
    const expected = [9, 8];
    assert.deepStrictEqual(actual, expected);
  });
  test("transpose", () => {
    const expected = pl.DataFrame({
      column_0: [1, 1],
      column_1: [2, 2],
      column_2: [3, 3],
    });
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [1, 2, 3],
    });
    const actual = df.transpose();
    assertFrameEqual(actual, expected);
  });
  test("transpose:includeHeader", () => {
    const expected = pl.DataFrame({
      column: ["a", "b"],
      column_0: [1, 1],
      column_1: [2, 2],
      column_2: [3, 3],
    });
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [1, 2, 3],
    });
    const actual = df.transpose({ includeHeader: true });
    assertFrameEqual(actual, expected);
  });
  test("transpose:columnNames", () => {
    const expected = pl.DataFrame({
      a: [1, 1],
      b: [2, 2],
      c: [3, 3],
    });
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [1, 2, 3],
    });
    const actual = df.transpose({
      includeHeader: false,
      columnNames: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("transpose:columnNames:array", () => {
    const expected = pl.DataFrame({
      a: [1, 1],
      b: [2, 2],
      c: [3, 3],
    });
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [1, 2, 3],
    });
    const actual = df.transpose({
      includeHeader: false,
      columnNames: ["a", "b", "c"],
    });
    assertFrameEqual(actual, expected);
  });
  test("transpose:columnNames:generator", () => {
    const expected = pl.DataFrame({
      col_0: [1, 1],
      col_1: [2, 2],
      col_2: [3, 3],
    });
    function* namesGenerator() {
      const baseName = "col_";
      let count = 0;
      while (true) {
        const name = `${baseName}${count}`;
        yield name;
        count++;
      }
    }
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [1, 2, 3],
    });
    const actual = df.transpose({
      includeHeader: false,
      columnNames: namesGenerator(),
    });
    assertFrameEqual(actual, expected);
  });
  test("var", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [6, 7, 8],
        ham: ["a", "b", "c"],
      })
      .var();
    const expected = pl.DataFrame([
      pl.Series("foo", [1]),
      pl.Series("bar", [1]),
      pl.Series("ham", [null], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("var:ddof", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4, 5] });
    // sample variance (ddof=1, default)
    assert.equal(df.var().getColumn("a").get(0), 2.5);
    // population variance (ddof=0)
    assert.equal(df.var(0).getColumn("a").get(0), 2);
  });
  test("vstack", () => {
    const df1 = pl.DataFrame({
      foo: [1, 2],
      bar: [6, 7],
      ham: ["a", "b"],
    });
    const df2 = pl.DataFrame({
      foo: [3, 4],
      bar: [8, 9],
      ham: ["c", "d"],
    });
    let actual = df1.vstack(df2);
    const expected = pl.DataFrame({
      foo: [1, 2, 3, 4],
      bar: [6, 7, 8, 9],
      ham: ["a", "b", "c", "d"],
    });
    assertFrameEqual(actual, expected);
    actual = df1.extend(df2);
    assertFrameEqual(df1, expected);
    assertFrameEqual(actual, expected);
  });
  test("withColumn:series", () => {
    const actual = df
      .clone()
      .withColumn(pl.Series("col_a", ["a", "a", "a"], pl.Utf8));
    const expected = pl.DataFrame([
      pl.Series("foo", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
      pl.Series("col_a", ["a", "a", "a"], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withColumn:expr", () => {
    const actual = df.clone().withColumn(pl.lit("a").alias("col_a"));

    const expected = pl.DataFrame([
      pl.Series("foo", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
      pl.Series("col_a", ["a", "a", "a"], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withColumns:series", () => {
    const actual = df
      .clone()
      .withColumns(
        pl.Series("col_a", ["a", "a", "a"], pl.Utf8),
        pl.Series("col_b", ["b", "b", "b"], pl.Utf8),
      );
    const expected = pl.DataFrame([
      pl.Series("foo", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
      pl.Series("col_a", ["a", "a", "a"], pl.Utf8),
      pl.Series("col_b", ["b", "b", "b"], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withColumns:expr", () => {
    const actual = df
      .clone()
      .withColumns(pl.lit("a").alias("col_a"), pl.lit("b").alias("col_b"));
    const expected = pl.DataFrame([
      pl.Series("foo", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
      pl.Series("col_a", ["a", "a", "a"], pl.Utf8),
      pl.Series("col_b", ["b", "b", "b"], pl.Utf8),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withColumnRenamed:positional", () => {
    const actual = df.clone().withColumnRenamed("foo", "apple");

    const expected = pl.DataFrame([
      pl.Series("apple", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withColumnRenamed:named", () => {
    const actual = df
      .clone()
      .withColumnRenamed({ existing: "foo", replacement: "apple" });

    const expected = pl.DataFrame([
      pl.Series("apple", [1, 2, 9], pl.Int16),
      pl.Series("bar", [6, 2, 8], pl.Int16),
    ]);
    assertFrameEqual(actual, expected);
  });
  test("withRowIndex", () => {
    let actual = df.withRowIndex();
    let expected = df.clone();
    expected.insertAtIdx(0, pl.Series("index", [0, 1, 2], pl.Int16));
    assertFrameEqual(actual, expected);
    actual = df.withRowIndex("idx", 100);
    expected = df.clone();
    expected.insertAtIdx(0, pl.Series("idx", [100, 101, 102], pl.Int16));
    assertFrameEqual(actual, expected);
  });
  test("df from JSON with multiple struct", () => {
    const rows = [
      {
        id: 1,
        name: "one",
        attributes: {
          b: false,
          bb: true,
          s: "one",
          x: 1,
          att2: { s: "two", y: 2, att3: { s: "three", y: 3 } },
        },
      },
    ];

    const actual = pl.DataFrame(rows);
    const expected = `shape: (1,)
Series: 'attributes' [struct[5]]
[
	{false,true,"one",1.0,{"two",2.0,{"three",3.0}}}
]`;
    assert.deepStrictEqual(
      actual.select("attributes").toSeries().toString(),
      expected,
    );
  });
  test("df from JSON with struct", () => {
    const rows = [
      {
        id: 1,
        name: "one",
        attributes: { b: false, bb: true, s: "one", x: 1 },
      },
      {
        id: 2,
        name: "two",
        attributes: { b: false, bb: true, s: "two", x: 2 },
      },
      {
        id: 3,
        name: "three",
        attributes: { b: false, bb: true, s: "three", x: 3 },
      },
    ];

    let actual = pl.DataFrame(rows);
    assert.deepStrictEqual(actual.schema, {
      id: pl.Float64,
      name: pl.String,
      attributes: pl.Struct([
        new pl.Field("b", pl.Bool),
        new pl.Field("bb", pl.Bool),
        new pl.Field("s", pl.String),
        new pl.Field("x", pl.Float64),
      ]),
    });

    let expected = `shape: (3, 3)
┌─────┬───────┬──────────────────────────┐
│ id  ┆ name  ┆ attributes               │
│ --- ┆ ---   ┆ ---                      │
│ f64 ┆ str   ┆ struct[4]                │
╞═════╪═══════╪══════════════════════════╡
│ 1.0 ┆ one   ┆ {false,true,"one",1.0}   │
│ 2.0 ┆ two   ┆ {false,true,"two",2.0}   │
│ 3.0 ┆ three ┆ {false,true,"three",3.0} │
└─────┴───────┴──────────────────────────┘`;
    assert.deepStrictEqual(actual.toString(), expected);

    const schema = {
      id: pl.Int32,
      name: pl.String,
      attributes: pl.Struct([
        new pl.Field("b", pl.Bool),
        new pl.Field("bb", pl.Bool),
        new pl.Field("s", pl.String),
        new pl.Field("x", pl.Int16),
      ]),
    };
    actual = pl.DataFrame(rows, { schema: schema });
    expected = `shape: (3, 3)
┌─────┬───────┬────────────────────────┐
│ id  ┆ name  ┆ attributes             │
│ --- ┆ ---   ┆ ---                    │
│ i32 ┆ str   ┆ struct[4]              │
╞═════╪═══════╪════════════════════════╡
│ 1   ┆ one   ┆ {false,true,"one",1}   │
│ 2   ┆ two   ┆ {false,true,"two",2}   │
│ 3   ┆ three ┆ {false,true,"three",3} │
└─────┴───────┴────────────────────────┘`;
    assert.deepStrictEqual(actual.toString(), expected);
    assert.deepStrictEqual(
      actual.getColumn("name").toArray(),
      rows.map((e) => e["name"]),
    );
    assert.deepStrictEqual(
      actual.getColumn("attributes").toArray(),
      rows.map((e) => e["attributes"]),
    );
  });
  test("pivot:values-with-options", () => {
    {
      const df = pl.DataFrame({
        a: pl.Series([1, 2, 3]).cast(pl.Int32),
        b: pl
          .Series([
            [1, 1],
            [2, 2],
            [3, 3],
          ])
          .cast(pl.List(pl.Int32)),
      });

      const expected = pl
        .DataFrame({
          a: pl.Series([1, 2, 3]).cast(pl.Int32),
          "1": pl.Series([[1, 1], null, null]).cast(pl.List(pl.Int32)),
          "2": pl.Series([null, [2, 2], null]).cast(pl.List(pl.Int32)),
          "3": pl.Series([null, null, [3, 3]]).cast(pl.List(pl.Int32)),
        })
        .select("a", "1", "2", "3");

      const actual = df.pivot("b", {
        index: "a",
        on: "a",
        aggregateFunc: "first",
        sortColumns: true,
      });

      assertFrameEqual(actual, expected, true);
    }

    {
      const df = pl.DataFrame({
        a: ["beep", "bop"],
        b: ["a", "b"],
        c: ["s", "f"],
        d: [7, 8],
        e: ["x", "y"],
      });
      const actual = df.pivot(["a", "e"], {
        index: "b",
        on: ["b"],
        aggregateFunc: "first",
        separator: "|",
        maintainOrder: true,
      });

      const expected = pl.DataFrame({
        b: ["a", "b"],
        "a|a": ["beep", null],
        "a|b": [null, "bop"],
        "e|a": ["x", null],
        "e|b": [null, "y"],
      });
      assertFrameEqual(actual, expected, true);
    }
    {
      const df = pl.DataFrame({
        foo: ["A", "A", "B", "B", "C"],
        N: [1, 2, 2, 4, 2],
        bar: ["k", "l", "m", "n", "o"],
      });
      const actual = df.pivot(["N"], {
        index: "foo",
        on: "bar",
        aggregateFunc: "first",
      });

      const expected = pl.DataFrame({
        foo: ["A", "B", "C"],
        k: [1, null, null],
        l: [2, null, null],
        m: [null, 2, null],
        n: [null, 4, null],
        o: [null, null, 2],
      });

      assertFrameEqual(actual, expected, true);
    }
    {
      const df = pl.DataFrame({
        ix: [1, 1, 2, 2, 1, 2],
        col: ["a", "a", "a", "a", "b", "b"],
        foo: [0, 1, 2, 2, 7, 1],
        bar: [0, 2, 0, 0, 9, 4],
      });

      const actual = df.pivot(["foo", "bar"], {
        index: "ix",
        on: "col",
        aggregateFunc: "sum",
        separator: "/",
      });

      const expected = pl.DataFrame({
        ix: [1, 2],
        "foo/a": [1, 4],
        "foo/b": [7, 1],
        "bar/a": [2, 0],
        "bar/b": [9, 4],
      });
      assertFrameEqual(actual, expected, true);
    }
    {
      const df = pl.DataFrame({
        idx: ["a", "b", "b", "a", "b", "b", "a", "b"],
        val: [0, 1, 2, 3, 4, 5, 6, 7],
        grb: [1, 1, 1, 1, 2, 2, 2, 2],
      });
      let actual = df.groupBy("grb").pivot("idx", "val").sum();
      let expected = `shape: (2, 3)
┌─────┬─────┬──────┐
│ grb ┆ a   ┆ b    │
│ --- ┆ --- ┆ ---  │
│ f64 ┆ f64 ┆ f64  │
╞═════╪═════╪══════╡
│ 1.0 ┆ 3.0 ┆ 3.0  │
│ 2.0 ┆ 6.0 ┆ 16.0 │
└─────┴─────┴──────┘`;
      assert.deepStrictEqual(actual.toString(), expected);
      actual = df.groupBy("grb").pivot("idx", "val").first();
      expected = `shape: (2, 3)
┌─────┬─────┬─────┐
│ grb ┆ a   ┆ b   │
│ --- ┆ --- ┆ --- │
│ f64 ┆ f64 ┆ f64 │
╞═════╪═════╪═════╡
│ 1.0 ┆ 0.0 ┆ 1.0 │
│ 2.0 ┆ 6.0 ┆ 4.0 │
└─────┴─────┴─────┘`;
      assert.deepStrictEqual(actual.toString(), expected);
      const _iactual = df
        .groupBy("grb")
        .pivot("idx", "val")
        [Symbol.for("nodejs.util.inspect.custom")]();
      const fn = () => df.groupBy("grb").pivot("idx", "").first();
      assert.throws(fn, /must specify both pivotCol and valuesCol/);
    }
  });
  test("pivot:options-only", () => {
    {
      const df = pl.DataFrame({
        a: pl.Series([1, 2, 3]).cast(pl.Int32),
        b: pl
          .Series([
            [1, 1],
            [2, 2],
            [3, 3],
          ])
          .cast(pl.List(pl.Int32)),
      });

      const expected = pl
        .DataFrame({
          a: pl.Series([1, 2, 3]).cast(pl.Int32),
          "1": pl.Series([[1, 1], null, null]).cast(pl.List(pl.Int32)),
          "2": pl.Series([null, [2, 2], null]).cast(pl.List(pl.Int32)),
          "3": pl.Series([null, null, [3, 3]]).cast(pl.List(pl.Int32)),
        })
        .select("a", "1", "2", "3");

      const actual = df.pivot({
        values: "b",
        index: "a",
        on: "a",
        aggregateFunc: "first",
        sortColumns: true,
      });

      assertFrameEqual(actual, expected, true);
    }

    {
      const df = pl.DataFrame({
        a: ["beep", "bop"],
        b: ["a", "b"],
        c: ["s", "f"],
        d: [7, 8],
        e: ["x", "y"],
      });
      const actual = df.pivot({
        values: ["a", "e"],
        index: "b",
        on: ["b"],
        aggregateFunc: "first",
        separator: "|",
        maintainOrder: true,
      });

      const expected = pl.DataFrame({
        b: ["a", "b"],
        "a|a": ["beep", null],
        "a|b": [null, "bop"],
        "e|a": ["x", null],
        "e|b": [null, "y"],
      });
      assertFrameEqual(actual, expected, true);
    }
    {
      const df = pl.DataFrame({
        foo: ["A", "A", "B", "B", "C"],
        N: [1, 2, 2, 4, 2],
        bar: ["k", "l", "m", "n", "o"],
      });
      const actual = df.pivot({
        values: ["N"],
        index: "foo",
        on: "bar",
        aggregateFunc: "first",
      });
      const expected = pl.DataFrame({
        foo: ["A", "B", "C"],
        k: [1, null, null],
        l: [2, null, null],
        m: [null, 2, null],
        n: [null, 4, null],
        o: [null, null, 2],
      });

      assertFrameEqual(actual, expected, true);
    }
    {
      const df = pl.DataFrame({
        ix: [1, 1, 2, 2, 1, 2],
        col: ["a", "a", "a", "a", "b", "b"],
        foo: [0, 1, 2, 2, 7, 1],
        bar: [0, 2, 0, 0, 9, 4],
      });

      const actual = df.pivot({
        values: ["foo", "bar"],
        index: "ix",
        on: "col",
        aggregateFunc: "sum",
        separator: "/",
      });

      const expected = pl.DataFrame({
        ix: [1, 2],
        "foo/a": [1, 4],
        "foo/b": [7, 1],
        "bar/a": [2, 0],
        "bar/b": [9, 4],
      });
      assertFrameEqual(actual, expected, true);
    }
  });
  test("reverse", () => {
    const df = pl.DataFrame({ key: ["a", "b", "c"], val: [1, 2, 3] });
    const actual = df.reverse();
    const expected = pl.DataFrame({ key: ["c", "b", "a"], val: [3, 2, 1] });
    assertFrameEqual(actual, expected);
  });
  test("count", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3, 4],
      b: [1, 2, 1, null],
      c: [null, null, null, null],
    });
    const actual = df.count();
    assert.deepStrictEqual(actual.toObject(), { a: [4], b: [3], c: [0] });
  });
  test("product", () => {
    const df = pl.DataFrame({
      a: [1, 2, 3],
      b: [0.5, 4, 10],
      c: [true, true, false],
    });
    const actual = df.product();
    assert.deepStrictEqual(actual.toObject(), { a: [6], b: [20], c: [0] });
  });
  test("gatherEvery", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4], b: [5, 6, 7, 8] });
    assertFrameEqual(df.gatherEvery(2), pl.DataFrame({ a: [1, 3], b: [5, 7] }));
  });
  test("gatherEvery:offset", () => {
    const df = pl.DataFrame({ a: [1, 2, 3, 4], b: [5, 6, 7, 8] });
    assertFrameEqual(
      df.gatherEvery(2, 1),
      pl.DataFrame({ a: [2, 4], b: [6, 8] }),
    );
  });
  test("nUnique", () => {
    const df = pl.DataFrame({
      a: [1, 1, 2, 3, 4, 5],
      b: [0.5, 0.5, 1.0, 2.0, 3.0, 3.0],
      c: [true, true, true, false, true, true],
    });
    assert.equal(df.nUnique(), 5);
  });
  test("nUnique:subset", () => {
    const df = pl.DataFrame({
      a: [1, 1, 2, 3, 4, 5],
      b: [0.5, 0.5, 1.0, 2.0, 3.0, 3.0],
      c: [true, true, true, false, true, true],
    });
    assert.equal(df.nUnique(["b", "c"]), 4);
  });
  test("nUnique:single", () => {
    const df = pl.DataFrame({ a: [1, 1, 2, 3, 4, 5] });
    assert.equal(df.nUnique("a"), 5);
    assert.equal(df.nUnique(pl.col("a")), 5);
  });
  test("getColumnIndex", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
    });
    assert.equal(df.getColumnIndex("ham"), 2);
    assert.equal(df.getColumnIndex("foo"), 0);
  });
  test("clear", () => {
    const df = pl.DataFrame({
      a: [null, 2, 3, 4],
      b: [0.5, null, 2.5, 13],
      c: [true, true, false, null],
    });
    const cleared = df.clear();
    assert.deepStrictEqual(cleared.shape, { height: 0, width: 3 });
    assert.deepStrictEqual(cleared.columns, df.columns);
    assert.deepStrictEqual(cleared.dtypes, df.dtypes);
  });
  test("clear:n", () => {
    const df = pl.DataFrame({
      a: [null, 2, 3, 4],
      b: [0.5, null, 2.5, 13],
      c: [true, true, false, null],
    });
    const cleared = df.clear(2);
    assert.deepStrictEqual(cleared.shape, { height: 2, width: 3 });
    assert.deepStrictEqual(cleared.toObject(), {
      a: [null, null],
      b: [null, null],
      c: [null, null],
    });
  });
  test("clear:invalid", () => {
    const df = pl.DataFrame({ a: [1, 2, 3] });
    assert.throws(() => df.clear(-1));
  });
  test("item", () => {
    const df = pl.DataFrame({ a: [1, 2, 3], b: [4, 5, 6] });
    assert.equal(df.item(1, 1), 5);
    assert.equal(df.item(2, "b"), 6);
    assert.equal(df.item(-1, "a"), 3);
  });
  test("item:single", () => {
    const df = pl.DataFrame({ a: [1, 2, 3], b: [4, 5, 6] });
    const scalar = df.select(pl.col("a").mul(pl.col("b")).sum()).item();
    assert.equal(scalar, 32);
  });
  test("item:errors", () => {
    const df = pl.DataFrame({ a: [1, 2, 3], b: [4, 5, 6] });
    assert.throws(() => df.item());
    assert.throws(() => df.item(1));
  });
  test("toDummies", () => {
    const df = pl.DataFrame({
      foo: pl.Series("foo", [1, 2], pl.Int64),
      bar: pl.Series("bar", [3, 4], pl.Int64),
      ham: ["a", "b"],
    });
    const actual = df.toDummies();
    const expected = pl.DataFrame({
      foo_1: pl.Series("foo_1", [1, 0], pl.UInt8),
      foo_2: pl.Series("foo_2", [0, 1], pl.UInt8),
      bar_3: pl.Series("bar_3", [1, 0], pl.UInt8),
      bar_4: pl.Series("bar_4", [0, 1], pl.UInt8),
      ham_a: pl.Series("ham_a", [1, 0], pl.UInt8),
      ham_b: pl.Series("ham_b", [0, 1], pl.UInt8),
    });
    assertFrameEqual(actual, expected);
  });
  test("toDummies:subset", () => {
    const df = pl.DataFrame({
      foo: pl.Series("foo", [1, 2], pl.Int64),
      bar: pl.Series("bar", [3, 4], pl.Int64),
      ham: ["a", "b"],
    });
    const actual = df.toDummies("ham");
    assert.deepStrictEqual(actual.columns, ["foo", "bar", "ham_a", "ham_b"]);
    // non-selected columns keep their original position and values
    assert.deepStrictEqual(actual.getColumn("foo").toArray(), [1, 2]);
  });
  test("toDummies:dropFirst", () => {
    const df = pl.DataFrame({
      foo: pl.Series("foo", [1, 2], pl.Int64),
      ham: ["a", "b"],
    });
    const actual = df.toDummies(undefined, { dropFirst: true });
    assert.deepStrictEqual(actual.columns, ["foo_2", "ham_b"]);
  });
  test("toDummies:separator", () => {
    const df = pl.DataFrame({
      foo: pl.Series("foo", [1, 2], pl.Int64),
      ham: ["a", "b"],
    });
    const actual = df.toDummies("foo", { separator: ":" });
    assert.deepStrictEqual(actual.columns, ["foo:1", "foo:2", "ham"]);
  });
});
describe("join", () => {
  test("on", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
    });
    const actual = df.join(otherDF, { on: "ham" });

    const expected = pl.DataFrame({
      foo: [1, 2],
      bar: [6.0, 7.0],
      ham: ["a", "b"],
      apple: ["x", "y"],
    });
    assertFrameEqual(actual, expected);
  });
  test("validate", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "a", "a"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
    });
    const actual = df.join(otherDF, { on: "ham", validate: "m:1" });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "a", "a"],
      apple: ["x", "x", "x"],
    });
    assertFrameEqual(actual, expected);
    const f = () => df.join(otherDF, { on: "ham", validate: "1:1" });
    assert.throws(f, /join keys did not fulfill 1:1 validation/i);
  });
  test("on:multiple-columns", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo: [1, 10, 11],
    });
    const actual = df.join(otherDF, { on: ["ham", "foo"] });

    const expected = pl.DataFrame({
      foo: [1],
      bar: [6.0],
      ham: ["a"],
      apple: ["x"],
    });
    assertFrameEqual(actual, expected);
  });
  test("on:left&right", () => {
    const df = pl.DataFrame({
      foo_left: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo_right: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      leftOn: ["foo_left", "ham"],
      rightOn: ["foo_right", "ham"],
    });

    const expected = pl.DataFrame({
      foo_left: [1],
      bar: [6.0],
      ham: ["a"],
      apple: ["x"],
    });
    assertFrameEqual(actual, expected);
  });
  test("on:left&right", () => {
    const df = pl.DataFrame({
      foo_left: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo_right: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      leftOn: ["foo_left", "ham"],
      rightOn: ["foo_right", "ham"],
    });

    const expected = pl.DataFrame({
      foo_left: [1],
      bar: [6.0],
      ham: ["a"],
      apple: ["x"],
    });
    assertFrameEqual(actual, expected);
  });
  test("on throws error if only 'leftOn' is specified", () => {
    const df = pl.DataFrame({
      foo_left: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo_right: [1, 10, 11],
    });
    const f = () =>
      df.join(otherDF, {
        leftOn: ["foo_left", "ham"],
      } as any);
    assert.throws(f, TypeError);
  });
  test("on throws error if only 'rightOn' is specified", () => {
    const df = pl.DataFrame({
      foo_left: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo_right: [1, 10, 11],
    });
    const f = () =>
      df.join(otherDF, {
        rightOn: ["foo_right", "ham"],
      } as any);
    assert.throws(f, TypeError);
  });
  test("on takes precedence over left&right", () => {
    const df = pl.DataFrame({
      foo_left: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo_right: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      on: "ham",
      leftOn: ["foo_left", "ham"],
      rightOn: ["foo_right", "ham"],
    } as any);
    const expected = pl.DataFrame({
      foo_left: [1, 2],
      bar: [6.0, 7.0],
      ham: ["a", "b"],
      apple: ["x", "y"],
      foo_right: [1, 10],
    });
    assertFrameEqual(actual, expected);
  });
  test("how:left", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      on: "ham",
      how: "left",
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
      apple: ["x", "y", null],
      foo_right: [1, 10, null],
    });
    assertFrameEqual(actual, expected);
  });
  test("how:full", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y"],
      ham: ["a", "d"],
      foo: [1, 10],
    });
    let actual = df.join(otherDF, {
      on: "ham",
      how: "full",
    });
    let expected = pl.DataFrame({
      foo: [1, 2, 3, null],
      bar: [6, 7, 8, null],
      ham: ["a", "b", "c", null],
      apple: ["x", null, null, "y"],
      ham_right: ["a", null, null, "d"],
      foo_right: [1, null, null, 10],
    });
    assertFrameEqual(actual, expected);
    actual = df.join(otherDF, {
      on: "ham",
      how: "full",
      coalesce: true,
    });
    expected = pl.DataFrame({
      foo: [1, 2, 3, null],
      bar: [6, 7, 8, null],
      ham: ["a", "b", "c", "d"],
      apple: ["x", null, null, "y"],
      foo_right: [1, null, null, 10],
    });
    assertFrameEqual(actual, expected);
  });
  test("suffix", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      on: "ham",
      how: "left",
      suffix: "_other",
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
      apple: ["x", "y", null],
      foo_other: [1, 10, null],
    });
    assertFrameEqual(actual, expected);
  });
  test("coalesce:false", () => {
    const df = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6.0, 7.0, 8.0],
      ham: ["a", "b", "c"],
    });
    const otherDF = pl.DataFrame({
      apple: ["x", "y", "z"],
      ham: ["a", "b", "d"],
      foo: [1, 10, 11],
    });
    const actual = df.join(otherDF, {
      on: "ham",
      how: "left",
      suffix: "_suffix",
      coalesce: false,
    });
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [6, 7, 8],
      ham: ["a", "b", "c"],
      apple: ["x", "y", null],
      ham_suffix: ["a", "b", null],
      foo_suffix: [1, 10, null],
    });
    assertFrameEqual(actual, expected);
  });
  test("asof_cross_join", () => {
    const left = pl
      .DataFrame({ a: [-10, 5, 10], left_val: ["a", "b", "c"] })
      .sort("a");
    const right = pl
      .DataFrame({
        a: [1, 2, 3, 6, 7],
        right_val: [1, 2, 3, 6, 7],
      })
      .sort("a");

    //  only test dispatch of asof join
    let out = left.joinAsof(right, { on: "a" });
    assert.deepStrictEqual(out.shape, { height: 3, width: 3 });

    out = left.lazy().joinAsof(right.lazy(), { on: "a" }).collectSync();
    assert.deepStrictEqual(out.shape, { height: 3, width: 3 });

    // only test dispatch of cross join
    out = left.join(right, { how: "cross" });
    assert.deepStrictEqual(out.shape, { height: 15, width: 4 });

    left.lazy().join(right.lazy(), { how: "cross" }).collectSync();
    assert.deepStrictEqual(out.shape, { height: 15, width: 4 });
  });
  test("nullsEqual", () => {
    const left = pl.DataFrame({ a: [1, null, 2], l: ["x", "y", "z"] });
    const right = pl.DataFrame({ a: [null, 2], r: ["p", "q"] });
    // Default: nulls never match.
    const noMatch = left.join(right, { on: "a", how: "inner" });
    assert.deepStrictEqual(noMatch.getColumn("a").toArray(), [2]);
    // nullsEqual: null on the left matches null on the right.
    const withNull = left.join(right, {
      on: "a",
      how: "inner",
      nullsEqual: true,
    });
    assert.deepStrictEqual(
      [...withNull.getColumn("a").toArray()].sort(
        (x, y) => (x ?? 0) - (y ?? 0),
      ),
      [null, 2],
    );
  });
  test("maintainOrder", () => {
    const left = pl.DataFrame({ a: [3, 1, 2], l: ["c", "a", "b"] });
    const right = pl.DataFrame({ a: [1, 2, 3], r: [10, 20, 30] });
    const out = left.join(right, {
      on: "a",
      how: "inner",
      maintainOrder: "left",
    });
    // Preserves left frame's row order.
    assert.deepStrictEqual(out.getColumn("a").toArray(), [3, 1, 2]);
  });
  test("buildSide", () => {
    const left = pl.DataFrame({ a: [1, 2, 3], l: ["a", "b", "c"] });
    const right = pl.DataFrame({ a: [1, 2, 3], r: [10, 20, 30] });
    // build_side is a performance hint; result must be identical.
    const auto = left.join(right, { on: "a", how: "inner" });
    for (const side of [
      "left",
      "right",
      "force_left",
      "force_right",
    ] as const) {
      const out = left.join(right, { on: "a", how: "inner", buildSide: side });
      assertFrameEqualIgnoringOrder(out, auto);
    }
  });
});
describe("joinAsOf", () => {
  const df = pl.DataFrame({ a: [1, 1, 1, 2, 2, 2], b: [2, 1, 3, 1, 2, 3] });
  test("errors when not sorted", () => {
    assert.throws(() => df.joinAsof(df, { on: "b" }), /sorted/i);
  });

  test("does not error when not sorted but by is specified", () => {
    assert.doesNotThrow(() => df.joinAsof(df, { on: "b", by: "a" }));
  });

  test("skips sortedness check when checkSortedness is false", () => {
    const df = pl.DataFrame({ a: [1, 1, 1, 2, 2, 2], b: [2, 1, 3, 1, 2, 3] });

    assert.doesNotThrow(() =>
      df.joinAsof(df, { on: "b", checkSortedness: false }),
    );
  });
  test("allowExactMatches", () => {
    const left = pl.DataFrame({ t: [1, 2, 3], lv: ["a", "b", "c"] }).sort("t");
    const right = pl.DataFrame({ t: [1, 2, 3], rv: [10, 20, 30] }).sort("t");
    // Default (allowExactMatches=true): equal keys match.
    const inclusive = left.joinAsof(right, { on: "t", strategy: "backward" });
    assert.deepStrictEqual(inclusive.getColumn("rv").toArray(), [10, 20, 30]);
    // allowExactMatches=false: strictly-less-than, so t=1 has no earlier match.
    const strict = left.joinAsof(right, {
      on: "t",
      strategy: "backward",
      allowExactMatches: false,
    });
    assert.deepStrictEqual(strict.getColumn("rv").toArray(), [null, 10, 20]);
  });
  test("coalesce", () => {
    const left = pl.DataFrame({ t: [1, 2, 3], lv: ["a", "b", "c"] }).sort("t");
    const right = pl.DataFrame({ t: [1, 2, 3], rv: [10, 20, 30] }).sort("t");
    // coalesce=false keeps both key columns (right key gets a suffix).
    const kept = left.joinAsof(right, {
      leftOn: "t",
      rightOn: "t",
      strategy: "backward",
      coalesce: false,
    });
    assert.ok(kept.columns.includes("t"));
    assert.ok(kept.columns.some((c) => c !== "t" && c.startsWith("t")));
  });
});
describe("io", () => {
  const df = pl.DataFrame([
    pl.Series("foo", [1, 2, 9], pl.Int16),
    pl.Series("bar", [6, 2, 8], pl.Int16),
  ]);
  test("writeCSV:string", () => {
    const actual = df.clone().writeCSV().toString();
    const expected = "foo,bar\n1,6\n2,2\n9,8\n";
    assert.deepStrictEqual(actual, expected);
  });
  test("writeCSV:string:sep", () => {
    const actual = df.clone().writeCSV({ separator: "X" }).toString();
    const expected = "fooXbar\n1X6\n2X2\n9X8\n";
    assert.deepStrictEqual(actual, expected);
  });
  test("writeCSV:string:quote", () => {
    const df = pl.DataFrame({
      bar: ["a,b,c", "d,e,f", "g,h,i"],
      foo: [1, 2, 3],
    });
    const actual = df.writeCSV({ quoteChar: "^" }).toString();
    const expected = "bar,foo\n^a,b,c^,1.0\n^d,e,f^,2.0\n^g,h,i^,3.0\n";
    assert.deepStrictEqual(actual, expected);
  });
  test("writeCSV:string:quoteStyle:floatScientific:decimalComma", () => {
    const df = pl.DataFrame({ a: [1.5, 1e20], s: ["x", "y,z"] });
    assert.deepStrictEqual(
      df.writeCSV({ quoteStyle: "always" }).toString(),
      '"a","s"\n"1.5","x"\n"1e+20","y,z"\n',
    );
    assert.deepStrictEqual(
      df.writeCSV({ quoteStyle: "never" }).toString(),
      "a,s\n1.5,x\n1e+20,y,z\n",
    );
    assert.deepStrictEqual(
      df.writeCSV({ floatScientific: true }).toString(),
      'a,s\n1.5e0,x\n1e20,"y,z"\n',
    );
    assert.deepStrictEqual(
      df.writeCSV({ decimalComma: true, separator: ";" }).toString(),
      "a;s\n1,5;x\n1e+20;y,z\n",
    );
  });
  test("writeCSV:string:header", () => {
    const actual = df
      .clone()
      .writeCSV({ separator: "X", includeHeader: false, lineTerminator: "|" })
      .toString();
    const expected = "1X6|2X2|9X8|";
    assert.deepStrictEqual(actual, expected);
  });
  test("writeCSV:stream", (done) => {
    const df = pl.DataFrame([
      pl.Series("foo", [1, 2, 3], pl.UInt32),
      pl.Series("bar", ["a", "b", "c"]),
    ]);
    let body = "";
    const writeStream = new Stream.Writable({
      write(chunk, _encoding, callback) {
        body += chunk;
        callback(null);
      },
    });
    df.writeCSV(writeStream);
    const newDF = pl.readCSV(body);
    assertFrameEqual(newDF, df);
    done();
  });
  test("writeCSV:path", (done) => {
    const df = pl.DataFrame([
      pl.Series("foo", [1, 2, 3], pl.UInt32),
      pl.Series("bar", ["a", "b", "c"]),
    ]);
    const p = "./test-write-csv-path.csv";
    df.writeCSV(p);
    const newDF = pl.readCSV(p);
    assertFrameEqual(newDF, df);
    fs.rmSync(p);
    done();
  });
  test("writeCSV:path:quoteStyle:floatScientific:decimalComma", () => {
    const df = pl.DataFrame({ a: [1.5, 1e20], s: ["x", "y,z"] });
    const p = "./test-write-csv-options.csv";
    df.writeCSV(p, { quoteStyle: "always" });
    assert.deepStrictEqual(
      fs.readFileSync(p, "utf8"),
      '"a","s"\n"1.5","x"\n"1e+20","y,z"\n',
    );
    df.writeCSV(p, { floatScientific: true });
    assert.deepStrictEqual(
      fs.readFileSync(p, "utf8"),
      'a,s\n1.5e0,x\n1e20,"y,z"\n',
    );
    df.writeCSV(p, { decimalComma: true, separator: ";" });
    assert.deepStrictEqual(
      fs.readFileSync(p, "utf8"),
      "a;s\n1,5;x\n1e+20;y,z\n",
    );
    fs.rmSync(p);
  });
  test("toRecords", () => {
    const df = pl.DataFrame({
      foo: [1],
      bar: ["a"],
    });
    const expected = [{ foo: 1.0, bar: "a" }];
    const actual = df.toRecords();
    assert.deepStrictEqual(actual, expected);
  });
  test("toRecords:date", () => {
    const dt = new Date(Date.UTC(2026, 0, 1, 6, 0, 0));
    const df = pl
      .DataFrame({
        date: [dt],
      })
      .withColumn(pl.col("date").cast(pl.Date).alias("date"));
    const expected = [
      {
        date: new Date(
          Date.UTC(dt.getFullYear(), dt.getMonth(), dt.getDate(), 0, 0, 0, 0),
        ),
      },
    ];
    const actual = df.toRecords();
    assert.deepStrictEqual(JSON.stringify(actual), JSON.stringify(expected));
  });
  test("toRecords:datetime", () => {
    const dt = new Date(Date.UTC(2014, 0, 1, 6, 0, 0));
    const expected = [{ datetime: dt }];
    const timeUnits = ["us", "ns", "ms"];

    timeUnits.forEach((unit: any) => {
      const df = pl.DataFrame([pl.Series("datetime", [dt], pl.Datetime(unit))]);
      const actual = df.toRecords();
      assert.deepStrictEqual(JSON.stringify(actual), JSON.stringify(expected));
    });
  });
  test("toRecords:time", () => {
    const expected = [
      { time: "00:00:00.000000001" },
      { time: "04:43:20.000000001" },
    ];
    const timeUnits = [1, 17000000000001];
    const df = pl.DataFrame([pl.Series("time", timeUnits, pl.Time)]);
    const actual = df.toRecords();
    assert.deepStrictEqual(JSON.stringify(actual), JSON.stringify(expected));
  });
  test("toRecords:struct:scalar", () => {
    // first() and pl.lit give a scalar column, which yields owned struct values
    const df = pl.DataFrame({ a: [1, 2], b: ["x", "y"] });
    const first = df.select(
      pl
        .struct([pl.col("a"), pl.col("b")])
        .first()
        .alias("s"),
    );
    assert.deepStrictEqual(first.row(0), [{ a: 1, b: "x" }]);
    assert.deepStrictEqual(first.toRecords(), [{ s: { a: 1, b: "x" } }]);
    const lit = df.select(
      pl.col("a"),
      pl
        .struct([
          pl.lit(1).alias("q"),
          pl.lit(null).alias("n"),
          pl.struct([pl.lit("z").alias("x")]).alias("inner"),
        ])
        .alias("s"),
    );
    const s = { q: 1, n: null, inner: { x: "z" } };
    assert.deepStrictEqual(lit.getColumn("s").toArray(), [s, s]);
    assert.deepStrictEqual(lit.toRecords(), [
      { a: 1, s },
      { a: 2, s },
    ]);
    assert.deepStrictEqual(lit.rows(), [
      [1, s],
      [2, s],
    ]);
    assert.deepStrictEqual(lit.row(-1), [2, s]);
    const nullStruct = df.select(
      pl.col("a"),
      pl
        .struct([pl.col("a")])
        .filter(pl.col("a").gt(5))
        .first()
        .alias("s"),
    );
    assert.deepStrictEqual(nullStruct.toRecords(), [
      { a: 1, s: null },
      { a: 2, s: null },
    ]);
  });
  test("toRecords:quoteChar:emptyHeader", () => {
    const csv = `|name|,||
|John|,|green|
|Anna|,|red|
`;
    const df = pl.readCSV(csv, { quoteChar: "|" });
    const actual = df.toRecords();
    const expected = [
      { name: "John", "": "green" },
      { name: "Anna", "": "red" },
    ];
    assert.deepStrictEqual(actual, expected);
  });
  test("toObject", () => {
    const expected = {
      foo: [1],
      bar: ["a"],
    };
    const df = pl.DataFrame(expected);

    const actual = df.toObject();
    assert.deepStrictEqual(actual, expected);
  });
  test("writeJSON:lines", () => {
    const rows = [{ foo: 1.1 }, { foo: 3.1 }, { foo: 3.1 }];
    const actual = pl.DataFrame(rows).writeJSON({ format: "lines" }).toString();
    const expected = rows
      .map((r) => JSON.stringify(r))
      .join("\n")
      .concat("\n");
    assert.deepStrictEqual(actual, expected);
  });
  test("writeJSON:stream", (done) => {
    const df = pl.DataFrame([
      pl.Series("foo", [1, 2, 3], pl.UInt32),
      pl.Series("bar", ["a", "b", "c"]),
    ]);

    let body = "";
    const writeStream = new Stream.Writable({
      write(chunk, _encoding, callback) {
        body += chunk;
        callback(null);
      },
    });
    df.writeJSON(writeStream, { format: "json" });
    const newDF = pl.readJSON(body).select("foo", "bar");
    assertFrameEqual(newDF, df);
    done();
  });
  test("writeJSON:path", (done) => {
    const df = pl.DataFrame([
      pl.Series("foo", [1, 2, 3], pl.UInt32),
      pl.Series("bar", ["a", "b", "c"]),
    ]);
    df.writeJSON("./test.json", { format: "json" });
    const newDF = pl.readJSON("./test.json").select("foo", "bar");
    assertFrameEqual(newDF, df);
    fs.rmSync("./test.json");
    done();
  });

  test("writeJSON:rows", () => {
    const rows = [{ foo: 1.1 }, { foo: 3.1 }, { foo: 3.1 }];
    const expected = JSON.stringify(rows);
    const actual = pl
      .readRecords(rows)
      .writeJSON({ format: "json" })
      .toString();
    assert.deepStrictEqual(actual, expected);
  });
  test("toSeries", () => {
    const s = pl.Series([1, 2, 3]);
    const actual = s.clone().toFrame().toSeries();
    assertSeriesEqual(actual, s);
  });
});
describe("create", () => {
  test("from empty", () => {
    const df = pl.DataFrame();
    assert.deepStrictEqual(df.isEmpty(), true);
  });
  test("empty with schema", () => {
    const schema = {
      s: pl.String,
      b: pl.Bool,
      i: pl.Int32,
      d: pl.Datetime("ms"),
      a: pl.Struct([
        new pl.Field("b", pl.Bool),
        new pl.Field("bb", pl.Bool),
        new pl.Field("s", pl.String),
        new pl.Field("x", pl.Float64),
      ]),
    };
    for (const data of [{}, null, undefined]) {
      const df = pl.DataFrame(data, { schema });
      assert.deepStrictEqual(df.isEmpty(), true);
      assert.deepStrictEqual(df.columns, ["s", "b", "i", "d", "a"]);
    }
  });
  test("df with schema column name", () => {
    const df = pl.DataFrame({ schema: [1] });
    assert.deepStrictEqual(df.columns, ["schema"]);
  });
  test("from object with series values", () => {
    const src = pl.Series("original", [1, 2, 3], pl.Int32);
    const df = pl.DataFrame({ renamed: src as any });

    assert.deepStrictEqual(df.columns, ["renamed"]);
    assertSeriesEqual(
      df.getColumn("renamed"),
      pl.Series("renamed", [1, 2, 3], pl.Int32),
    );
  });
  test("from empty-object", () => {
    const df = pl.DataFrame({});
    assert.deepStrictEqual(df.isEmpty(), true);
  });
  test("duration dtype", () => {
    let df = pl.DataFrame(
      { duration: [1, 1] },
      { schema: { duration: pl.Duration("ms") } },
    );
    assert.deepStrictEqual(df.getColumn("duration").dtype, pl.Duration("ms"));
    df = pl.DataFrame({
      duration: pl.Series("duration", [1, 1], pl.Duration("ms")),
    });
    assert.deepStrictEqual(df.getColumn("duration").dtype, pl.Duration("ms"));
  });
  test("duration dtype keeps time unit", () => {
    for (const tu of ["us", "ns"] as const) {
      const s = pl.Series("duration", [1500, 2500], pl.Duration(tu));
      assert.deepStrictEqual(s.dtype, pl.Duration(tu));
      assert.deepStrictEqual(pl.DataFrame({ duration: s }).schema, {
        duration: pl.Duration(tu),
      });
      assert.deepStrictEqual(s.cast(s.dtype).toArray(), [1500, 2500]);
    }
  });
  test("invalid date is null", () => {
    const good = new Date(Date.UTC(2024, 0, 1));
    const bad = new Date(Number.NaN);
    assert.deepStrictEqual(pl.Series("d", [good, bad, null]).toArray(), [
      good,
      null,
      null,
    ]);
    assert.deepStrictEqual(
      pl.DataFrame([{ d: good }, { d: bad }]).toRecords(),
      [{ d: good }, { d: null }],
    );
    assert.deepStrictEqual(pl.DataFrame([{ d: [good, bad] }]).toRecords(), [
      { d: [good, null] },
    ]);
    assert.deepStrictEqual(pl.Series("d", [[good, bad]]).toArray(), [
      [good, null],
    ]);
    assert.deepStrictEqual(
      pl
        .DataFrame({ a: [1] })
        .select(pl.lit(bad))
        .toRecords(),
      [{ literal: null }],
    );
    assert.deepStrictEqual(
      pl
        .DataFrame({ d: [good] })
        .select(pl.col("d").extendConstant(bad, 1))
        .getColumn("d")
        .toArray(),
      [good, null],
    );
  });
  test("all supported types", () => {
    const df = pl.DataFrame({
      bool: [true, null],
      date: pl.Series("", [new Date(), new Date()], pl.Date),
      date_nulls: pl.Series("", [null, new Date()], pl.Date),
      datetime: pl.Series("", [new Date(), new Date()]),
      datetime_nulls: pl.Series("", [null, new Date()]),
      duration: pl.Series("duration", [null, null], pl.Duration("ms")),
      string: ["a", "b"],
      string_nulls: [null, "a"],
      categorical: pl.Series("", ["one", "two"], pl.Categorical),
      categorical_nulls: pl.Series("", ["apple", null], pl.Categorical),
      list: [[1], [2, 3]],
      float_64: [1, 2],
      float_64_nulls: [1, null],
      uint_64: [1n, 2n],
      uint_64_null: [null, 2n],
      int_8_typed: Int8Array.from([1, 2]),
      int_16_typed: Int16Array.from([1, 2]),
      int_32_typed: Int32Array.from([1, 2]),
      int_64_typed: BigInt64Array.from([1n, 2n]),
      uint_8_typed: Uint8Array.from([1, 2]),
      uint_16_typed: Uint16Array.from([1, 2]),
      uint_32_typed: Uint32Array.from([1, 2]),
      uint_64_typed: BigUint64Array.from([1n, 2n]),
      float_32_typed: Float32Array.from([1.1, 2.2]),
      float_64_typed: Float64Array.from([1.1, 2.2]),
    });
    const expectedSchema = {
      bool: pl.Bool,
      date: pl.Date,
      date_nulls: pl.Date,
      datetime: pl.Datetime("ms", ""),
      datetime_nulls: pl.Datetime("ms", ""),
      duration: pl.Duration("ms"),
      string: pl.String,
      string_nulls: pl.String,
      categorical: pl.Categorical,
      categorical_nulls: pl.Categorical,
      list: pl.List(pl.Float64),
      float_64: pl.Float64,
      float_64_nulls: pl.Float64,
      uint_64: pl.UInt64,
      uint_64_null: pl.UInt64,
      int_8_typed: pl.Int8,
      int_16_typed: pl.Int16,
      int_32_typed: pl.Int32,
      int_64_typed: pl.Int64,
      uint_8_typed: pl.UInt8,
      uint_16_typed: pl.UInt16,
      uint_32_typed: pl.UInt32,
      uint_64_typed: pl.UInt64,
      float_32_typed: pl.Float32,
      float_64_typed: pl.Float64,
    };
    const actual = df.schema;
    assert.deepStrictEqual(actual, expectedSchema);
  });
  test("from series-array", () => {
    const s1 = pl.Series("num", [1, 2, 3]);
    const s2 = pl.Series(
      "date",
      [null, Date.now(), Date.now()],
      pl.Datetime("ms"),
    );
    const df = pl.DataFrame([s1, s2]);
    assertSeriesEqual(df.getColumn("num"), s1);
    assertSeriesEqual(df.getColumn("date"), s2);
  });
  test("from arrays", () => {
    const columns = [
      [1, 2, 3],
      [1, 2, 2],
    ];

    const df = pl.DataFrame(columns);

    assert.deepStrictEqual(df.getColumns()[0].toArray(), columns[0]);
    assert.deepStrictEqual(df.getColumns()[1].toArray(), columns[1]);
  });
  test("from arrays: orient=col", () => {
    const columns = [
      [1, 2, 3],
      [1, 2, 2],
    ];

    const df = pl.DataFrame(columns, { orient: "col" });

    assert.deepStrictEqual(df.getColumns()[0].toArray(), columns[0]);
    assert.deepStrictEqual(df.getColumns()[1].toArray(), columns[1]);
  });
  test("from arrays: orient=row", () => {
    const rows = [
      [1, 2, 3],
      [1, 2, 2],
    ];

    const df = pl.readRecords(rows);

    assert.deepStrictEqual(df.row(0).sort(), rows[0]);
    assert.deepStrictEqual(df.row(1).sort(), rows[1]);
  });
  test("from arrays with column names: orient=col", () => {
    const columns = [
      [1, 2, 3],
      [1, 2, 2],
    ];

    const expectedColumnNames = ["a", "b"];
    const df = pl.DataFrame(columns, {
      columns: expectedColumnNames,
      orient: "col",
    });

    assert.deepStrictEqual(df.getColumns()[0].toArray(), columns[0]);
    assert.deepStrictEqual(df.getColumns()[1].toArray(), columns[1]);
    assert.deepStrictEqual(df.columns, expectedColumnNames);
  });
  test("from arrays: invalid ", () => {
    const columns = [
      [1, 2, 3],
      [1, 2, 2],
    ];

    const fn = () => pl.DataFrame(columns, { columns: ["a", "b", "c", "d"] });
    assert.throws(fn);
  });
  test("from arrays with columns, orient=row", () => {
    const rows = [
      [1, 2, 3],
      [1, 2, 2],
    ];
    const expectedColumns = ["a", "b", "c"];
    const df = pl.DataFrame(rows, { columns: expectedColumns, orient: "row" });

    assert.deepStrictEqual(df.row(0).sort(), rows[0].sort());
    assert.deepStrictEqual(df.row(1).sort(), rows[1].sort());
    assert.deepStrictEqual(df.columns, expectedColumns);
  });
  test("from row objects, inferred schema", () => {
    const rows = [
      { num: 1, date: new Date(Date.now()), string: "foo1" },
      { num: 1, date: new Date(Date.now()), string: 1 },
    ];

    const expected = [
      rows[0],
      { num: 1, date: rows[1].date, string: rows[1].string.toString() },
    ];

    const df = pl.readRecords(rows, { inferSchemaLength: 1 });
    assert.deepStrictEqual(df.toRecords(), expected);
    assert.deepStrictEqual(df.schema, {
      num: pl.Float64,
      date: pl.Datetime("ms", ""),
      string: pl.String,
    });
  });
  test("from row objects, inferred schema, empty array", () => {
    const df = pl.readRecords([
      { a: [], b: 0 },
      { a: [""], b: 0 },
    ]);
    assert.deepStrictEqual(df.schema, {
      a: pl.List(pl.String),
      b: pl.Float64,
    });
  });
  test("from row objects, with schema", () => {
    const rows = [
      { num: 1, date: "foo", string: "foo1" },
      { num: 1, date: "foo" },
    ];

    const expected = [
      { num: 1, date: rows[0].date.toString(), string: "foo1" },
      { num: 1, date: rows[1].date.toString(), string: null },
    ];

    const schema = {
      num: pl.Int32,
      date: pl.String,
      string: pl.String,
    };
    const df = pl.readRecords(rows, { schema });
    assert.deepStrictEqual(df.toRecords(), expected);
    assert.deepStrictEqual(df.schema, schema);
  });

  test("from nulls", () => {
    const df = pl.DataFrame({ nulls: [null, null, null] });
    const expected = pl.DataFrame([
      pl.Series("nulls", [null, null, null], pl.Float64),
    ]);
    assertFrameStrictEqual(df, expected);
  });
  test("from list types", () => {
    const int8List = [
      Int8Array.from([1, 2, 3]),
      Int8Array.from([2]),
      Int8Array.from([1, 1, 1]),
    ];
    const expected: any = {
      num_list: [[1, 2], [], [3, null]],
      bool_list: [[true, null], [], [false]],
      str_list: [["a", null], ["b", "c"], []],
      bigint_list: [[1n], [2n, 3n], []],
      int8_list: int8List,
    };
    expected.int8_list = int8List.map((i) => [...i]);
    const df = pl.DataFrame(expected);

    assert.deepStrictEqual(df.toObject(), expected);
  });
  test("negative BigInt in DataFrame and readRecords", () => {
    const df = pl.DataFrame({ a: [-1n, 5n], b: [5n, -1n] });
    assert.deepStrictEqual(df.schema, { a: pl.Int64, b: pl.Int64 });
    assert.deepStrictEqual(df.toRecords(), [
      { a: -1, b: 5 },
      { a: 5, b: -1 },
    ]);

    const r1 = pl.readRecords([{ a: -1n }, { a: 5n }]);
    assert.deepStrictEqual(r1.schema, { a: pl.Int64 });
    assert.deepStrictEqual(r1.toRecords(), [{ a: -1 }, { a: 5 }]);

    const r2 = pl.readRecords([{ a: 5n }, { a: -1n }]);
    assert.deepStrictEqual(r2.schema, { a: pl.Int64 });
    assert.deepStrictEqual(r2.toRecords(), [{ a: 5 }, { a: -1 }]);

    const r3 = pl.readRecords([{ a: null }, { a: 5n }, { a: -1n }]);
    assert.deepStrictEqual(r3.schema, { a: pl.Int64 });
    assert.deepStrictEqual(r3.toRecords(), [{ a: null }, { a: 5 }, { a: -1 }]);

    const r4 = pl.readRecords([{ a: 1n }, { a: 5n }]);
    assert.deepStrictEqual(r4.schema, { a: pl.UInt64 });
    assert.deepStrictEqual(r4.toRecords(), [{ a: 1n }, { a: 5n }]);

    const r5 = pl.readRecords([{ a: [5n] }, { a: [-1n] }]);
    assert.deepStrictEqual(r5.schema, { a: pl.List(pl.Int64) });
    assert.deepStrictEqual(r5.toRecords(), [{ a: [5] }, { a: [-1] }]);

    const r6 = pl.readRecords([{ a: { x: 5n } }, { a: { x: -1n } }]);
    assert.deepStrictEqual(r6.schema, {
      a: pl.Struct({ x: pl.Int64 }),
    });
    assert.deepStrictEqual(r6.toRecords(), [{ a: { x: 5 } }, { a: { x: -1 } }]);

    const r7 = pl.readRecords([{ a: -1n }], { schema: { a: pl.Int64 } });
    assert.deepStrictEqual(r7.toRecords(), [{ a: -1 }]);

    assert.throws(() =>
      pl.readRecords([{ a: -1n }], { schema: { a: pl.UInt64 } }),
    );

    const aboveI64Max = 2n ** 63n;
    const softNull = pl.readRecords(
      [{ a: -1n }, { a: 2n }, { a: aboveI64Max }],
      { inferSchemaLength: 2 },
    );
    assert.deepStrictEqual(softNull.schema, { a: pl.Int64 });
    assert.deepStrictEqual(softNull.toRecords(), [
      { a: -1 },
      { a: 2 },
      { a: null },
    ]);

    const r8 = pl.readRecords([{ a: -1n }, { a: aboveI64Max }]);
    assert.notDeepStrictEqual(r8.schema.a, pl.Float64);
    assert.deepStrictEqual(r8.schema, { a: pl.String });
    assert.deepStrictEqual(r8.toRecords(), [
      { a: "-1" },
      { a: aboveI64Max.toString() },
    ]);
  });
  test("with schema", () => {
    const df = pl.DataFrame(
      {
        x: [1, 2, 3],
        y: ["1", "2", "3"],
      },
      {
        schema: {
          x: pl.Int32,
          y: pl.String,
        },
      },
    );
    assert.deepStrictEqual(df.schema, { x: pl.Int32, y: pl.String });
  });
  test("with schema", () => {
    const df = pl.DataFrame(
      {
        a: [1, 2, 3],
        b: ["1", "2", "3"],
      },
      {
        schema: {
          x: pl.Int32,
          y: pl.String,
        },
      },
    );
    assert.deepStrictEqual(df.schema, { x: pl.Int32, y: pl.String });
  });
  test("with schema overrides", () => {
    const df = pl.DataFrame(
      {
        a: [1, 2, 3],
        b: ["1", "2", "3"],
      },
      {
        schemaOverrides: {
          a: pl.Int32,
        },
      },
    );
    assert.deepStrictEqual(df.schema, { a: pl.Int32, b: pl.String });
  });
  test("errors if schemaOverrides and schema are both specified", () => {
    const fn = () =>
      pl.DataFrame(
        {
          a: [1, 2, 3],
          b: ["1", "2", "3"],
        },
        {
          schema: {
            x: pl.Int32,
            y: pl.String,
          },
          schemaOverrides: {
            a: pl.Int32,
          },
        },
      );
    assert.throws(fn);
  });
  test("errors if schema mismatch", () => {
    const fn = () => {
      pl.DataFrame(
        {
          a: [1, 2, 3],
          b: ["1", "2", "3"],
        },
        {
          schema: {
            a: pl.Int32,
            b: pl.String,
            c: pl.Int32,
          },
        },
      );
    };
    assert.throws(fn);
  });
});
describe("arithmetic", () => {
  test("add", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .add(1);
    const expected = pl.DataFrame({
      foo: [2, 3, 4],
      bar: [5, 6, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("sub", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .sub(1);
    const expected = pl.DataFrame({
      foo: [0, 1, 2],
      bar: [3, 4, 5],
    });
    assertFrameEqual(actual, expected);
  });
  test("div", () => {
    const actual = pl
      .DataFrame({
        foo: [2, 4, 6],
        bar: [2, 2, 2],
      })
      .div(2);
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [1, 1, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("mul", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .mul(2);
    const expected = pl.DataFrame({
      foo: [2, 4, 6],
      bar: [6, 4, 2],
    });
    assertFrameEqual(actual, expected);
  });
  test("rem", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .rem(2);
    const expected = pl.DataFrame({
      foo: [1, 0, 1],
      bar: [1, 0, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("plus", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .plus(1);
    const expected = pl.DataFrame({
      foo: [2, 3, 4],
      bar: [5, 6, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("minus", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .minus(1);
    const expected = pl.DataFrame({
      foo: [0, 1, 2],
      bar: [3, 4, 5],
    });
    assertFrameEqual(actual, expected);
  });
  test("divideBy", () => {
    const actual = pl
      .DataFrame({
        foo: [2, 4, 6],
        bar: [2, 2, 2],
      })
      .divideBy(2);
    const expected = pl.DataFrame({
      foo: [1, 2, 3],
      bar: [1, 1, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("multiplyBy", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .multiplyBy(2);
    const expected = pl.DataFrame({
      foo: [2, 4, 6],
      bar: [6, 4, 2],
    });
    assertFrameEqual(actual, expected);
  });
  test("modulo", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .modulo(2);
    const expected = pl.DataFrame({
      foo: [1, 0, 1],
      bar: [1, 0, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("add:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .add(pl.Series([3, 2, 1]));
    const expected = pl.DataFrame({
      foo: [4, 4, 4],
      bar: [7, 7, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("sub:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .sub(pl.Series([1, 2, 3]));
    const expected = pl.DataFrame({
      foo: [0, 0, 0],
      bar: [3, 3, 3],
    });
    assertFrameEqual(actual, expected);
  });
  test("div:series", () => {
    const actual = pl
      .DataFrame({
        foo: [2, 4, 6],
        bar: [2, 2, 2],
      })
      .div(pl.Series([2, 2, 1]));
    const expected = pl.DataFrame({
      foo: [1, 2, 6],
      bar: [1, 1, 2],
    });
    assertFrameEqual(actual, expected);
  });
  test("mul:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .mul(pl.Series([2, 3, 1]));
    const expected = pl.DataFrame({
      foo: [2, 6, 3],
      bar: [6, 6, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("rem:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .rem(pl.Series([1, 1, 3]));
    const expected = pl.DataFrame({
      foo: [0, 0, 0],
      bar: [0, 0, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("plus:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .plus(pl.Series([3, 2, 1]));
    const expected = pl.DataFrame({
      foo: [4, 4, 4],
      bar: [7, 7, 7],
    });
    assertFrameEqual(actual, expected);
  });
  test("minus:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [4, 5, 6],
      })
      .minus(pl.Series([1, 2, 3]));
    const expected = pl.DataFrame({
      foo: [0, 0, 0],
      bar: [3, 3, 3],
    });
    assertFrameEqual(actual, expected);
  });
  test("divideBy:series", () => {
    const actual = pl
      .DataFrame({
        foo: [2, 4, 6],
        bar: [2, 2, 2],
      })
      .divideBy(pl.Series([2, 2, 1]));
    const expected = pl.DataFrame({
      foo: [1, 2, 6],
      bar: [1, 1, 2],
    });
    assertFrameEqual(actual, expected);
  });
  test("multiplyBy:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .multiplyBy(pl.Series([2, 3, 1]));
    const expected = pl.DataFrame({
      foo: [2, 6, 3],
      bar: [6, 6, 1],
    });
    assertFrameEqual(actual, expected);
  });
  test("modulo:series", () => {
    const actual = pl
      .DataFrame({
        foo: [1, 2, 3],
        bar: [3, 2, 1],
      })
      .modulo(pl.Series([1, 1, 3]));
    const expected = pl.DataFrame({
      foo: [0, 0, 0],
      bar: [0, 0, 1],
    });
    assertFrameEqual(actual, expected);
  });
});

describe("meta", () => {
  test("array destructuring", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    const [col0] = df;
    assertSeriesEqual(col0, df.getColumn("os"));
    const [, version] = df;
    assertSeriesEqual(version, df.getColumn("version"));
    const [[row0Index0], [, row1Index1]] = df;
    assert.deepStrictEqual(row0Index0, "apple");
    assert.deepStrictEqual(row1Index1, 18.04);
  });
  test("object destructuring", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    const { os, version } = <any>df;
    assertSeriesEqual(os, df.getColumn("os"));
    assertSeriesEqual(version, df.getColumn("version"));
    const df2 = pl.DataFrame({
      fruits: ["apple", "orange"],
      cars: ["ford", "honda"],
    });
    const df3 = pl.DataFrame({ ...df, ...df2 });
    const expected = df.hstack(df2);
    assertFrameEqual(df3, expected);
  });
  test("object bracket notation", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });

    assertSeriesEqual(df["os"], df.getColumn("os"));
    assert.deepStrictEqual(df["os"][1], "linux");

    df["os"] = pl.Series(["mac", "ubuntu"]);
    assert.deepStrictEqual(df["os"][0], "mac");
  });
  test("object.keys shows column names", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    const keys = Object.keys(df);
    assert.deepStrictEqual(keys, df.columns);
  });
  test("object.values shows column values", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    const values = Object.values(df);
    assertSeriesEqual(values[0], df["os"]);
    assertSeriesEqual(values[1], df["version"]);
  });
  test("df rows", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    const actual = df[0][0];
    assert.deepStrictEqual(actual, df.getColumn("os").get(0));
  });

  test("proxy:has", () => {
    const df = pl.DataFrame({
      os: ["apple", "linux"],
      version: [10.12, 18.04],
    });
    assert.strictEqual("os" in df, true);
  });
  test("inspect & toString", () => {
    const df = pl.DataFrame({
      a: [1],
    });
    const expected = `shape: (1, 1)
┌─────┐
│ a   │
│ --- │
│ f64 │
╞═════╡
│ 1.0 │
└─────┘`;
    const actualInspect = df[Symbol.for("nodejs.util.inspect.custom")]();
    const dfString = df.toString();
    assert.deepStrictEqual(actualInspect, expected);
    assert.deepStrictEqual(dfString, expected);
  });
  test("toStringTag and DataFrame.isDataFrame", () => {
    const df = pl.DataFrame({
      a: [1],
    });

    assert.deepStrictEqual(df[Symbol.toStringTag], "DataFrame");
    assert.strictEqual(pl.DataFrame.isDataFrame(df), true);
    assert.strictEqual(pl.DataFrame.isDataFrame({}), false);
  });
  test("DataFrame.deserialize round-trip", () => {
    const df = pl.DataFrame({
      foo: [1, 2],
      bar: ["a", "b"],
    });

    const json = df.serialize("json");
    const fromJson = pl.DataFrame.deserialize(json, "json");
    assertFrameEqual(fromJson, df);

    const bincode = df.serialize("bincode");
    const fromBincode = pl.DataFrame.deserialize(bincode, "bincode");
    assertFrameEqual(fromBincode, df);
  });
});
test("Jupyter.display", () => {
  const df = pl.DataFrame({
    os: ["apple", "linux"],
    version: [10.12, 18.04],
  });
  assert.strictEqual(Symbol.for("Jupyter.display") in df, true);

  const actual = df[Symbol.for("Jupyter.display")]();

  assert.ok(actual instanceof Object);

  const dataResource = actual["application/vnd.dataresource+json"];
  assert.ok(dataResource instanceof Object);
  assert.ok(dataResource != null && "schema" in dataResource);
  assert.ok(dataResource != null && "data" in dataResource);
  assert.deepStrictEqual(dataResource["data"], [
    { os: "apple", version: 10.12 },
    { os: "linux", version: 18.04 },
  ]);

  const html = actual["text/html"];
  assert.ok(html.includes("apple"));
  assert.ok(html.includes("linux"));
  assert.ok(html.includes("10.12"));
  assert.ok(html.includes("18.04"));
});

describe("additional", () => {
  test("partitionBy", () => {
    const df = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      value: [1, 2, 3, 4],
    });
    const dfs = df
      .partitionBy(["label"], true, true)
      .map((df) => df.toObject());
    const expected = [
      {
        label: ["a", "a"],
        value: [1, 2],
      },
      {
        label: ["b", "b"],
        value: [3, 4],
      },
    ];

    assert.deepStrictEqual(dfs, expected);
  });
  test("partitionBy with callback", () => {
    const df = pl.DataFrame({
      label: ["a", "a", "b", "b"],
      value: [1, 2, 3, 4],
    });
    const dfs = df.partitionBy(["label"], true, true, (df) => df.toObject());

    const expected = [
      {
        label: ["a", "a"],
        value: [1, 2],
      },
      {
        label: ["b", "b"],
        value: [3, 4],
      },
    ];

    assert.deepStrictEqual(dfs, expected);
  });
  test("df from rows with schema", () => {
    const rows = [{ a: 1, b: 2, c: null, d: "foo" }];

    const df = pl.DataFrame(rows, {
      schema: { a: pl.Int32, b: pl.Int32, c: pl.Utf8, d: pl.String },
      orient: "row",
    });
    const actual = df.toRecords();
    assert.deepStrictEqual(actual, rows);
  });
  test("upsample", () => {
    const df = pl
      .DataFrame({
        date: [
          new Date(2024, 1, 1),
          new Date(2024, 3, 1),
          new Date(2024, 4, 1),
          new Date(2024, 5, 1),
        ],
        groups: ["A", "B", "A", "B"],
        values: [0, 1, 2, 3],
      })
      .withColumn(pl.col("date").cast(pl.Date).alias("date"))
      .sort("date");

    let actual = df
      .upsample("date", "1mo", "groups", true)
      .select(pl.col("*").forwardFill());

    let expected = pl
      .DataFrame({
        date: [
          new Date(2024, 1, 1),
          new Date(2024, 2, 1),
          new Date(2024, 3, 1),
          new Date(2024, 4, 1),
          new Date(2024, 3, 1),
          new Date(2024, 4, 1),
          new Date(2024, 5, 1),
        ],
        groups: ["A", "A", "A", "A", "B", "B", "B"],
        values: [0.0, 0.0, 0.0, 2.0, 1.0, 1.0, 3.0],
      })
      .withColumn(pl.col("date").cast(pl.Date).alias("date"));

    assertFrameEqual(actual, expected);

    actual = df
      .upsample({
        timeColumn: "date",
        every: "1mo",
        by: "groups",
        maintainOrder: true,
      })
      .select(pl.col("*").forwardFill());

    assertFrameEqual(actual, expected);

    actual = df
      .upsample({ timeColumn: "date", every: "1mo" })
      .select(pl.col("*").forwardFill());

    expected = pl
      .DataFrame({
        date: [
          new Date(2024, 1, 1),
          new Date(2024, 2, 1),
          new Date(2024, 3, 1),
          new Date(2024, 4, 1),
          new Date(2024, 5, 1),
        ],
        groups: ["A", "A", "B", "A", "B"],
        values: [0.0, 0.0, 1.0, 2.0, 3.0],
      })
      .withColumn(pl.col("date").cast(pl.Date).alias("date"));

    assertFrameEqual(actual, expected);

    actual = df
      .upsample({ timeColumn: "date", every: "1m" })
      .select(pl.col("*").forwardFill());

    assert.deepStrictEqual(actual.shape, { height: 174_241, width: 3 });
  });
});
