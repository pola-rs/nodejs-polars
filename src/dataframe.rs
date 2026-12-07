use crate::file::*;
use crate::prelude::*;
use crate::series::JsSeries;
use napi::bindgen_prelude::Object;
use polars::frame::row::Row;
use polars::frame::PivotColumnNaming;
use polars_core::utils::try_get_supertype;
use polars_io::csv::write::CsvWriterOptions;
use polars_io::mmap::MmapBytesReader;
use polars_utils::aliases::{PlFixedStateQuality, PlIndexMap};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::hash::BuildHasher;
use std::io::{BufReader, BufWriter, Cursor};
use std::num::NonZeroUsize;

#[napi(custom_finalize)]
#[derive(Clone)]
pub struct JsDataFrame {
    pub(crate) df: DataFrame,
    /// Bytes reported to V8 for this frame, or 0 if it was never reported.
    /// Only set once the frame crosses into JS; see [`crate::memory`].
    pub(crate) reported_size: i64,
}

impl JsDataFrame {
    pub(crate) fn new(df: DataFrame) -> JsDataFrame {
        JsDataFrame {
            df,
            reported_size: 0,
        }
    }

    /// Build a frame and report its size to V8 in one step.
    ///
    /// Use this at every `#[napi]` boundary that hands a new frame to JS, so
    /// the report is paired with the finalizer's withdrawal.
    pub(crate) fn reported(df: DataFrame, env: &Env) -> JsDataFrame {
        let mut d = JsDataFrame::new(df);
        d.report_to_v8(env);
        d
    }

    /// Report this frame's size to V8. Called as the frame crosses into JS.
    pub(crate) fn report_to_v8(&mut self, env: &Env) {
        if self.reported_size == 0 {
            let size = self.df.estimated_size() as i64;
            if crate::memory::report(env, size) {
                self.reported_size = size;
            }
        }
    }
}

impl ObjectFinalize for JsDataFrame {
    fn finalize(self, env: Env) -> napi::Result<()> {
        if self.reported_size != 0 {
            // Re-measured rather than cached: tracks a frame that grew after it
            // was reported, at the cost of an unbalanced pair when it did.
            let current = self.df.estimated_size() as i64;
            crate::memory::withdraw(&env, self.reported_size);
            crate::memory::record_drift(self.reported_size, current);
        }
        Ok(())
    }
}

pub(crate) fn to_series_collection(ps: Array) -> napi::Result<Vec<Column>> {
    let mut columns = Vec::new();
    for idx in 0..ps.len() {
        let item = ps
            .get::<ClassInstance<JsSeries>>(idx)?
            .ok_or_else(|| napi::Error::from_reason(format!("Expected Series at index {idx}")))?;
        columns.push(item.series.clone().into());
    }

    Ok(columns)
}
pub(crate) fn to_jsseries_collection(s: Vec<Series>) -> Vec<JsSeries> {
    s.into_iter().map(JsSeries::new).collect()
}

fn parse_single_byte(value: &str, field_name: &str) -> napi::Result<u8> {
    value
        .as_bytes()
        .first()
        .copied()
        .ok_or_else(|| napi::Error::from_reason(format!("{field_name} cannot be empty")))
}

#[napi(object)]
pub struct ReadCsvOptions {
    /// Stop reading from the csv after this number of rows is reached
    pub n_rows: Option<u32>,
    // used by error ignore logic
    pub infer_schema_length: Option<u32>,
    pub skip_rows: u32,
    /// Start reading after `skip_lines` lines. CSV escaping is not respected while skipping.
    pub skip_lines: Option<u32>,
    /// Optional indexes of the columns to project
    pub projection: Option<Vec<u32>>,
    /// Optional column names to project/ select.
    pub columns: Option<Vec<String>>,
    pub sep: Option<String>,
    pub schema: Option<Wrap<Schema>>,
    pub encoding: String,
    pub num_threads: Option<u32>,
    pub path: Option<String>,
    pub dtypes: Option<HashMap<String, Wrap<DataType>>>,
    pub chunk_size: u32,
    pub comment_prefix: Option<String>,
    pub null_values: Option<Wrap<NullValues>>,
    pub quote_char: Option<String>,
    pub skip_rows_after_header: u32,
    pub try_parse_dates: bool,
    pub row_index_name: Option<String>,
    pub row_index_offset: Option<u32>,

    /// Aggregates chunk afterwards to a single chunk.
    pub rechunk: bool,
    pub raise_if_empty: bool,
    pub truncate_ragged_lines: bool,
    pub missing_is_null: bool,
    /// Parse floats using a comma as the decimal separator instead of a period.
    pub decimal_comma: Option<bool>,
    pub low_memory: bool,
    pub has_header: bool,
    pub ignore_errors: bool,
    pub eol_char: String,
}

fn mmap_reader_to_df<'a>(
    env: &Env,
    csv: impl MmapBytesReader + 'a,
    options: ReadCsvOptions,
) -> napi::Result<JsDataFrame> {
    let separator = parse_single_byte(options.sep.as_deref().unwrap_or(","), "sep")?;
    let eol_char = parse_single_byte(&options.eol_char, "eol_char")?;
    let null_values = options.null_values.map(|w| w.0);
    let row_index = parse_row_index(options.row_index_name, options.row_index_offset);
    let projection = options
        .projection
        .map(|p: Vec<u32>| p.into_iter().map(|p| p as usize).collect());

    let quote_char = options.quote_char.map_or(None, |q| {
        if q.is_empty() {
            None
        } else {
            Some(q.as_bytes()[0])
        }
    });

    let encoding = match options.encoding.as_ref() {
        "utf8" => CsvEncoding::Utf8,
        "utf8-lossy" => CsvEncoding::LossyUtf8,
        e => return Err(JsPolarsErr::Other(format!("encoding not {} not implemented.", e)).into()),
    };

    let overwrite_dtype = options.dtypes.map(|overwrite_dtype| {
        overwrite_dtype
            .iter()
            .map(|(name, dtype)| {
                let dtype = dtype.0.clone();
                Field::new((&**name).into(), dtype)
            })
            .collect::<Schema>()
    });

    let df = CsvReadOptions::default()
        .with_infer_schema_length(Some(options.infer_schema_length.unwrap_or(100) as usize))
        .with_projection(projection.map(Arc::new))
        .with_has_header(options.has_header)
        .with_n_rows(options.n_rows.map(|i| i as usize))
        .with_skip_rows(options.skip_rows as usize)
        .with_skip_lines(options.skip_lines.unwrap_or(0) as usize)
        .with_ignore_errors(options.ignore_errors)
        .with_rechunk(options.rechunk)
        .with_chunk_size(options.chunk_size as usize)
        .with_columns(
            options
                .columns
                .map(|x| x.into_iter().map(PlSmallStr::from_string).collect()),
        )
        .with_n_threads(options.num_threads.map(|i| i as usize))
        .with_schema_overwrite(overwrite_dtype.map(Arc::new))
        .with_schema(options.schema.map(|schema| Arc::new(schema.0)))
        .with_low_memory(options.low_memory)
        .with_row_index(row_index)
        .with_skip_rows_after_header(options.skip_rows_after_header as usize)
        .with_raise_if_empty(options.raise_if_empty)
        .with_parse_options(
            CsvParseOptions::default()
                .with_separator(separator)
                .with_encoding(encoding)
                .with_missing_is_null(options.missing_is_null)
                .with_comment_prefix(options.comment_prefix.as_deref())
                .with_null_values(null_values)
                .with_try_parse_dates(options.try_parse_dates)
                .with_quote_char(quote_char)
                .with_eol_char(eol_char)
                .with_decimal_comma(options.decimal_comma.unwrap_or(false))
                .with_truncate_ragged_lines(options.truncate_ragged_lines),
        )
        .into_reader_with_file_handle(csv)
        .finish()
        .map_err(JsPolarsErr::from)?;

    Ok(JsDataFrame::reported(df, env))
}

#[napi(catch_unwind)]
pub fn read_csv(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadCsvOptions,
) -> napi::Result<JsDataFrame> {
    match path_or_buffer {
        Either::A(path) => mmap_reader_to_df(&env, std::fs::File::open(path)?, options),
        Either::B(buffer) => mmap_reader_to_df(&env, Cursor::new(buffer.as_ref()), options),
    }
}

#[napi(object)]
pub struct ReadJsonOptions {
    pub infer_schema_length: Option<u32>,
    pub batch_size: Option<u32>,
    pub format: Option<String>,
}

#[napi(object)]
pub struct WriteJsonOptions {
    pub format: String,
}
#[napi(catch_unwind)]
pub fn read_json(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadJsonOptions,
) -> napi::Result<JsDataFrame> {
    let infer_schema_length =
        NonZeroUsize::new(options.infer_schema_length.unwrap_or(100) as usize);
    let batch_size = NonZeroUsize::new(options.batch_size.unwrap_or(10000) as usize)
        .ok_or_else(|| napi::Error::from_reason("batch_size must be greater than 0".to_owned()))?;
    let format = match options.format.as_deref().unwrap_or("json") {
        "lines" => JsonFormat::JsonLines,
        "json" => JsonFormat::Json,
        _ => {
            return Err(napi::Error::from_reason(
                "format must be 'json' or 'lines'".to_owned(),
            ))
        }
    };
    let df = match path_or_buffer {
        Either::A(path) => {
            let f = File::open(&path)?;
            let reader = BufReader::new(f);
            JsonReader::new(reader)
                .infer_schema_len(infer_schema_length)
                .with_batch_size(batch_size)
                .with_json_format(format)
                .finish()
                .map_err(JsPolarsErr::from)?
        }
        Either::B(buf) => {
            let cursor = Cursor::new(buf.as_ref());
            JsonReader::new(cursor)
                .infer_schema_len(infer_schema_length)
                .with_batch_size(batch_size)
                .with_json_format(format)
                .finish()
                .map_err(JsPolarsErr::from)?
        }
    };
    Ok(JsDataFrame::reported(df, &env))
}

#[napi(object)]
pub struct ReadParquetOptions {
    pub columns: Option<Vec<String>>,
    pub projection: Option<Vec<i64>>,
    pub n_rows: Option<i64>,
    pub row_index_name: Option<String>,
    pub row_index_offset: Option<u32>,
}

#[napi(catch_unwind)]
pub fn read_parquet(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadParquetOptions,
    parallel: Wrap<ParallelStrategy>,
) -> napi::Result<JsDataFrame> {
    let columns = options.columns;

    let projection = options
        .projection
        .map(|projection| projection.into_iter().map(|p| p as usize).collect());
    let row_index = parse_row_index(options.row_index_name, options.row_index_offset);
    let n_rows = options.n_rows.map(|nr| nr as usize);

    let result = match path_or_buffer {
        Either::A(path) => {
            let f = File::open(&path)?;
            let reader = BufReader::new(f);
            ParquetReader::new(reader)
                .with_projection(projection)
                .with_columns(columns)
                .read_parallel(parallel.0)
                .with_slice(n_rows.map(|x| (0, x)))
                .with_row_index(row_index)
                .finish()
        }
        Either::B(buf) => {
            let cursor = Cursor::new(buf.as_ref());
            ParquetReader::new(cursor)
                .with_projection(projection)
                .with_columns(columns)
                .read_parallel(parallel.0)
                .with_slice(n_rows.map(|x| (0, x)))
                .with_row_index(row_index)
                .finish()
        }
    };
    let df = result.map_err(JsPolarsErr::from)?;
    Ok(JsDataFrame::reported(df, &env))
}

#[napi(object)]
pub struct ReadIpcOptions {
    pub columns: Option<Vec<String>>,
    pub projection: Option<Vec<i64>>,
    pub n_rows: Option<i64>,
    pub row_index_name: Option<String>,
    pub row_index_offset: Option<u32>,
}

#[napi(catch_unwind)]
pub fn read_ipc(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadIpcOptions,
) -> napi::Result<JsDataFrame> {
    let columns = options.columns;
    let projection = options
        .projection
        .map(|projection| projection.into_iter().map(|p| p as usize).collect());
    let row_index = parse_row_index(options.row_index_name, options.row_index_offset);
    let n_rows = options.n_rows.map(|nr| nr as usize);

    let result = match path_or_buffer {
        Either::A(path) => {
            let f = File::open(&path)?;
            let reader = BufReader::new(f);
            IpcReader::new(reader)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .with_row_index(row_index)
                .finish()
        }
        Either::B(buf) => {
            let cursor = Cursor::new(buf.as_ref());
            IpcReader::new(cursor)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .with_row_index(row_index)
                .finish()
        }
    };
    let df = result.map_err(JsPolarsErr::from)?;
    Ok(JsDataFrame::reported(df, &env))
}

#[napi(catch_unwind)]
pub fn read_ipc_stream(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadIpcOptions,
) -> napi::Result<JsDataFrame> {
    let columns = options.columns;
    let projection = options
        .projection
        .map(|projection| projection.into_iter().map(|p| p as usize).collect());
    let row_index = parse_row_index(options.row_index_name, options.row_index_offset);
    let n_rows = options.n_rows.map(|nr| nr as usize);

    let result = match path_or_buffer {
        Either::A(path) => {
            let f = File::open(&path)?;
            let reader = BufReader::new(f);
            IpcStreamReader::new(reader)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .with_row_index(row_index)
                .finish()
        }
        Either::B(buf) => {
            let cursor = Cursor::new(buf.as_ref());
            IpcStreamReader::new(cursor)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .with_row_index(row_index)
                .finish()
        }
    };
    let df = result.map_err(JsPolarsErr::from)?;
    Ok(JsDataFrame::reported(df, &env))
}

#[napi(object)]
pub struct ReadAvroOptions {
    pub columns: Option<Vec<String>>,
    pub projection: Option<Vec<i64>>,
    pub n_rows: Option<i64>,
}

#[napi(catch_unwind)]
pub fn read_avro(
    env: Env,
    path_or_buffer: Either<String, Buffer>,
    options: ReadAvroOptions,
) -> napi::Result<JsDataFrame> {
    use polars::io::avro::AvroReader;
    let columns = options.columns;
    let projection = options
        .projection
        .map(|projection| projection.into_iter().map(|p| p as usize).collect());
    let n_rows = options.n_rows.map(|nr| nr as usize);

    let result = match path_or_buffer {
        Either::A(path) => {
            let f = File::open(&path)?;
            let reader = BufReader::new(f);
            AvroReader::new(reader)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .finish()
        }
        Either::B(buf) => {
            let cursor = Cursor::new(buf.as_ref());
            AvroReader::new(cursor)
                .with_projection(projection)
                .with_columns(columns)
                .with_n_rows(n_rows)
                .finish()
        }
    };
    let df = result.map_err(JsPolarsErr::from)?;
    Ok(JsDataFrame::reported(df, &env))
}

#[napi(catch_unwind)]
pub fn from_rows(
    rows: Array,
    schema: Option<Wrap<Schema>>,
    infer_schema_length: Option<u32>,
    env: Env,
) -> napi::Result<JsDataFrame> {
    let schema_explicit = schema.is_some();
    let schema = match schema {
        Some(s) => s.0,
        None => {
            let infer_schema_length = infer_schema_length.unwrap_or(100) as usize;
            infer_rows_schema(&rows, infer_schema_length)
        }
    };
    let it: Vec<Row> = (0..rows.len())
        .map(|idx| {
            // reading a property of a null row would leave a pending JS TypeError
            let obj = match rows.get::<Unknown>(idx as u32).ok().flatten() {
                Some(v) if v.get_type()? == ValueType::Object => unsafe { v.cast::<Object>()? },
                _ => Object::new(&env)?,
            };

            let vals = schema
                .iter_fields()
                .map(|fld| {
                    let dtype: &DataType = fld.dtype();
                    let key: &PlSmallStr = fld.name();
                    let av = if let Ok(Some(unknown)) = obj.get::<Unknown>(key) {
                        coerce_js_anyvalue(unknown, dtype.clone(), env)
                    } else {
                        Ok(AnyValue::Null)
                    };
                    if schema_explicit {
                        av
                    } else {
                        Ok(av.unwrap_or(AnyValue::Null))
                    }
                })
                .collect::<napi::Result<Vec<AnyValue>>>()?;
            Ok(Row(vals))
        })
        .collect::<napi::Result<Vec<Row>>>()?;
    let df = DataFrame::from_rows_and_schema(&it, &schema).map_err(JsPolarsErr::from)?;
    Ok(JsDataFrame::reported(df, &env))
}

fn bin_config() -> bincode::config::Configuration {
    bincode::config::standard()
        .with_no_limit()
        .with_variable_int_encoding()
}

#[napi]
impl JsDataFrame {
    #[napi(catch_unwind)]
    pub fn to_js(&self, env: Env) -> napi::Result<napi::Unknown<'_>> {
        env.to_js_value(&self.df)
    }

    #[napi(catch_unwind)]
    pub fn serialize(&self, format: String) -> napi::Result<Buffer> {
        let buf = match format.as_ref() {
            "bincode" => bincode::serde::encode_to_vec(&self.df, bin_config())
                .map_err(|err| napi::Error::from_reason(err.to_string()))?,
            "json" => serde_json::to_vec(&self.df)
                .map_err(|err| napi::Error::from_reason(err.to_string()))?,
            _ => {
                return Err(napi::Error::from_reason(
                    "unexpected format. \n supported options are 'json', 'bincode'".to_owned(),
                ))
            }
        };
        Ok(Buffer::from(buf))
    }

    #[napi(factory, catch_unwind)]
    pub fn deserialize(env: Env, buf: Buffer, format: String) -> napi::Result<JsDataFrame> {
        let df: DataFrame = match format.as_ref() {
            "bincode" => bincode::serde::decode_from_slice(&buf, bin_config())
                .map(|(df, _)| df)
                .map_err(|err| napi::Error::from_reason(err.to_string()))?,
            "json" => serde_json::from_slice(&buf)
                .map_err(|err| napi::Error::from_reason(err.to_string()))?,
            _ => {
                return Err(napi::Error::from_reason(
                    "unexpected format. \n supported options are 'json', 'bincode'".to_owned(),
                ))
            }
        };
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(constructor)]
    pub fn from_columns(env: Env, columns: Array) -> napi::Result<JsDataFrame> {
        let cols = to_series_collection(columns)?;

        let df =
            DataFrame::new(cols.first().map_or(0, |c| c.len()), cols).map_err(JsPolarsErr::from)?;
        let mut df = JsDataFrame::new(df);
        df.report_to_v8(&env);
        Ok(df)
    }

    #[napi(catch_unwind)]
    pub fn estimated_size(&self) -> i64 {
        self.df.estimated_size() as i64
    }

    #[napi(catch_unwind)]
    pub fn to_string(&self) -> String {
        format!("{:?}", self.df)
    }

    #[napi(catch_unwind)]
    pub fn add(&self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let df = (&self.df + &s.series).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn sub(&self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let df = (&self.df - &s.series).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn div(&self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let df = (&self.df / &s.series).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn mul(&self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let df = (&self.df * &s.series).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn rem(&self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let df = (&self.df % &s.series).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn add_df(&self, env: Env, s: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = (&self.df + &s.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn sub_df(&self, env: Env, s: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = (&self.df - &s.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn div_df(&self, env: Env, s: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = (&self.df / &s.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn mul_df(&self, env: Env, s: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = (&self.df * &s.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn rem_df(&self, env: Env, s: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = (&self.df % &s.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn rechunk(&self, env: Env) -> JsDataFrame {
        let mut df = self.df.clone();
        df.rechunk_mut_par();
        JsDataFrame::reported(df, &env)
    }
    #[napi(catch_unwind)]
    pub fn fill_null(
        &self,
        env: Env,
        strategy: Wrap<FillNullStrategy>,
    ) -> napi::Result<JsDataFrame> {
        let df = self.df.fill_null(strategy.0).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    #[allow(clippy::too_many_arguments)]
    pub fn join(
        &self,
        other: &JsDataFrame,
        left_on: Vec<String>,
        right_on: Vec<String>,
        how: String,
        suffix: Option<String>,
        coalesce: Option<bool>,
        validate: Option<String>,
        nulls_equal: Option<bool>,
        maintain_order: Option<String>,
        build_side: Option<String>,
    ) -> napi::Result<JsDataFrame> {
        let how = match how.as_ref() {
            "left" => JoinType::Left,
            "inner" => JoinType::Inner,
            "full" => JoinType::Full,
            "semi" => JoinType::Semi,
            "anti" => JoinType::Anti,
            "asof" => JoinType::AsOf(Box::new(AsOfOptions {
                strategy: AsofStrategy::Backward,
                left_by: None,
                right_by: None,
                tolerance: None,
                tolerance_str: None,
                allow_eq: true,
                check_sortedness: true,
            })),
            "cross" => JoinType::Cross,
            "right" => JoinType::Right,
            _ => {
                return Err(napi::Error::from_reason(format!(
                    "join: {how} is not supported"
                )))
            }
        };

        let validation: JoinValidation = match validate.as_deref() {
            Some("m:m") => JoinValidation::ManyToMany,
            Some("m:1") => JoinValidation::ManyToOne,
            Some("1:m") => JoinValidation::OneToMany,
            Some("1:1") => JoinValidation::OneToOne,
            None => JoinValidation::ManyToMany,
            Some(unknown) => {
                return Err(napi::Error::from_reason(format!(
                    "Unknown join validation: {}",
                    unknown
                )))
            }
        };

        let coalesce = match (&how, coalesce) {
            (JoinType::Full, None) => JoinCoalesce::KeepColumns,
            (_, Some(false)) => JoinCoalesce::KeepColumns,
            _ => JoinCoalesce::CoalesceColumns, // Default is true
        };

        let maintain_order: MaintainOrderJoin = match maintain_order.as_deref() {
            None | Some("none") => MaintainOrderJoin::None,
            Some("left") => MaintainOrderJoin::Left,
            Some("right") => MaintainOrderJoin::Right,
            Some("left_right") => MaintainOrderJoin::LeftRight,
            Some("right_left") => MaintainOrderJoin::RightLeft,
            Some(unknown) => {
                return Err(napi::Error::from_reason(format!(
                    "Unknown maintain_order: {unknown}"
                )))
            }
        };

        let build_side: Option<JoinBuildSide> = match build_side.as_deref() {
            None | Some("auto") => None,
            Some("left") => Some(JoinBuildSide::PreferLeft),
            Some("right") => Some(JoinBuildSide::PreferRight),
            Some("force_left") => Some(JoinBuildSide::ForceLeft),
            Some("force_right") => Some(JoinBuildSide::ForceRight),
            Some(unknown) => {
                return Err(napi::Error::from_reason(format!(
                    "Unknown build_side: {unknown}"
                )))
            }
        };

        let df = self
            .df
            .join(
                &other.df,
                left_on,
                right_on,
                JoinArgs {
                    how: how,
                    suffix: suffix.map_or(None, |s| Some(PlSmallStr::from_string(s))),
                    coalesce,
                    validation,
                    nulls_equal: nulls_equal.unwrap_or(false),
                    maintain_order,
                    build_side,
                    ..Default::default()
                },
                None,
            )
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::new(df))
    }

    #[napi(catch_unwind)]
    pub fn get_columns(&self) -> Vec<JsSeries> {
        let cols: Vec<Series> = self
            .df
            .columns()
            .iter()
            .map(Column::as_materialized_series)
            .cloned()
            .collect();
        to_jsseries_collection(cols.to_vec())
    }

    /// Get column names
    #[napi(getter, catch_unwind)]
    pub fn columns(&self) -> Vec<&str> {
        self.df
            .columns()
            .iter()
            .map(|s| s.name().as_str())
            .collect()
    }

    #[napi(setter, js_name = "columns", catch_unwind)]
    pub fn set_columns(&mut self, names: Vec<String>) -> napi::Result<()> {
        self.df
            .set_column_names(&names)
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn with_column(&mut self, env: Env, s: &JsSeries) -> napi::Result<JsDataFrame> {
        let mut df = self.df.clone();
        df.with_column(s.series.clone().into())
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    /// Get datatypes
    #[napi(catch_unwind)]
    pub fn dtypes(&self) -> Vec<Wrap<DataType>> {
        self.df
            .columns()
            .iter()
            .map(|s| Wrap(s.dtype().clone()))
            .collect()
    }
    #[napi(catch_unwind)]
    pub fn n_chunks(&self) -> napi::Result<u32> {
        let n = self.df.first_col_n_chunks();
        Ok(n as u32)
    }

    #[napi(getter, catch_unwind)]
    pub fn shape(&self) -> Shape {
        self.df.shape().into()
    }
    #[napi(getter, catch_unwind)]
    pub fn height(&self) -> i64 {
        self.df.height() as i64
    }
    #[napi(getter, catch_unwind)]
    pub fn width(&self) -> i64 {
        self.df.width() as i64
    }
    #[napi(getter, catch_unwind)]
    pub fn schema(&self) -> Wrap<Schema> {
        Schema::from_iter(self.df.schema().iter_fields().collect::<Vec<_>>()).into()
    }
    #[napi(catch_unwind)]
    pub fn hstack_mut(&mut self, columns: Array) -> napi::Result<()> {
        let columns = to_series_collection(columns)?;
        self.df.hstack_mut(&columns).map_err(JsPolarsErr::from)?;
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn hstack(&self, env: Env, columns: Array) -> napi::Result<JsDataFrame> {
        let columns = to_series_collection(columns)?;
        let df = self.df.hstack(&columns).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    fn resync_size(&mut self, env: &Env) {
        if self.reported_size == 0 {
            return;
        } // never reported; leave alone
        let current = self.df.estimated_size() as i64;
        let delta = current - self.reported_size;
        if delta > 0 && crate::memory::report(env, delta) {
            self.reported_size = current;
        } else if delta < 0 {
            crate::memory::withdraw(env, -delta);
            self.reported_size = current;
        }
    }
    #[napi(catch_unwind)]
    pub fn extend(&mut self, env: Env, df: &JsDataFrame) -> napi::Result<()> {
        self.df.extend(&df.df.clone()).map_err(JsPolarsErr::from)?;
        self.resync_size(&env);
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn vstack_mut(&mut self, df: &JsDataFrame) -> napi::Result<()> {
        self.df.vstack_mut(&df.df).map_err(JsPolarsErr::from)?;
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn vstack(&self, env: Env, df: &JsDataFrame) -> napi::Result<JsDataFrame> {
        let df = self.df.vstack(&df.df).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn drop_in_place(&mut self, env: Env, name: String) -> napi::Result<JsSeries> {
        let s = self.df.drop_in_place(&name).map_err(JsPolarsErr::from)?;
        Ok(JsSeries::reported(s.take_materialized_series(), &env))
    }
    #[napi(catch_unwind)]
    pub fn drop_nulls(&self, env: Env, subset: Option<Vec<String>>) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .drop_nulls(subset.as_ref().map(|s| s.as_ref()))
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn drop(&self, env: Env, name: String, strict: Option<bool>) -> napi::Result<JsDataFrame> {
        // strict (default true) errors on a missing column; non-strict ignores it.
        if strict.unwrap_or(true) {
            let df = self.df.drop(&name).map_err(JsPolarsErr::from)?;
            Ok(JsDataFrame::reported(df, &env))
        } else {
            Ok(JsDataFrame::reported(self.df.drop_many([name]), &env))
        }
    }
    #[napi(catch_unwind)]
    pub fn drop_many(
        &self,
        env: Env,
        names: Vec<String>,
        strict: Option<bool>,
    ) -> napi::Result<JsDataFrame> {
        // When strict (default), verify every column exists before dropping.
        if strict.unwrap_or(true) {
            for name in &names {
                self.df.column(name).map_err(JsPolarsErr::from)?;
            }
        }
        Ok(JsDataFrame::reported(self.df.drop_many(names), &env))
    }
    #[napi(catch_unwind)]
    pub fn select_at_idx(&self, idx: i64) -> Option<JsSeries> {
        self.df
            .select_at_idx(idx as usize)
            .map(|s| JsSeries::new(s.clone().take_materialized_series()))
    }

    #[napi(catch_unwind)]
    pub fn find_idx_by_name(&self, name: String) -> Option<i64> {
        self.df.get_column_index(&name).map(|i| i as i64)
    }
    #[napi(catch_unwind)]
    pub fn column(&self, name: String) -> napi::Result<JsSeries> {
        let series = self
            .df
            .column(&name)
            .map(|s| JsSeries::new(s.clone().take_materialized_series()))
            .map_err(JsPolarsErr::from)?;
        Ok(series)
    }
    #[napi(catch_unwind)]
    pub fn select(&self, env: Env, selection: Vec<String>) -> napi::Result<JsDataFrame> {
        let df = self.df.select(selection).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn filter(&self, env: Env, mask: &JsSeries) -> napi::Result<JsDataFrame> {
        let filter_series = &mask.series;
        if let Ok(ca) = filter_series.bool() {
            let df = self.df.filter(ca).map_err(JsPolarsErr::from)?;
            Ok(JsDataFrame::reported(df, &env))
        } else {
            Err(napi::Error::from_reason(
                "Expected a boolean mask".to_owned(),
            ))
        }
    }
    #[napi(catch_unwind)]
    pub fn take(&self, env: Env, indices: Vec<u32>) -> napi::Result<JsDataFrame> {
        let indices = UInt32Chunked::from_vec(PlSmallStr::EMPTY, indices);
        let df = self.df.take(&indices).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn take_with_series(&self, env: Env, indices: &JsSeries) -> napi::Result<JsDataFrame> {
        let idx = indices.series.u32().map_err(JsPolarsErr::from)?;
        let df = self.df.take(idx).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn sort(
        &self,
        env: Env,
        by_column: Vec<String>,
        descending: Vec<bool>,
        nulls_last: Vec<bool>,
        maintain_order: bool,
        multithreaded: bool,
    ) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .sort(
                by_column,
                SortMultipleOptions {
                    descending,
                    nulls_last,
                    maintain_order,
                    multithreaded,
                    limit: None,
                },
            )
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn sort_in_place(
        &mut self,
        by_column: String,
        descending: bool,
        maintain_order: bool,
    ) -> napi::Result<()> {
        self.df
            .sort_in_place(
                [&by_column],
                SortMultipleOptions::default()
                    .with_order_descending(descending)
                    .with_maintain_order(maintain_order),
            )
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn replace(&mut self, column: String, new_col: &JsSeries) -> napi::Result<()> {
        self.df
            .replace(&column, new_col.series.clone().into())
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn rename(
        &mut self,
        column: String,
        new_col: String,
        strict: Option<bool>,
    ) -> napi::Result<()> {
        // Non-strict rename silently ignores a mapping whose source column is absent.
        if !strict.unwrap_or(true) && self.df.column(&column).is_err() {
            return Ok(());
        }
        self.df
            .rename(&column, PlSmallStr::from_string(new_col))
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn replace_at_idx(&mut self, index: f64, new_col: &JsSeries) -> napi::Result<()> {
        self.df
            .replace_column(index as usize, new_col.series.clone().into())
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn insert_at_idx(&mut self, index: f64, new_col: &JsSeries) -> napi::Result<()> {
        self.df
            .insert_column(index as usize, new_col.series.clone().into())
            .map_err(JsPolarsErr::from)?;
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn slice(&self, env: Env, offset: i64, length: i64) -> JsDataFrame {
        let df = self.df.slice(offset as i64, length as usize);
        JsDataFrame::reported(df, &env)
    }

    #[napi(catch_unwind)]
    pub fn head(&self, env: Env, length: Option<i64>) -> JsDataFrame {
        let length = length.map(|l| l as usize);
        let df = self.df.head(length);
        JsDataFrame::reported(df, &env)
    }
    #[napi(catch_unwind)]
    pub fn tail(&self, env: Env, length: Option<i64>) -> JsDataFrame {
        let length = length.map(|l| l as usize);
        let df = self.df.tail(length);
        JsDataFrame::reported(df, &env)
    }
    #[napi(catch_unwind)]
    pub fn is_unique(&self) -> napi::Result<JsSeries> {
        let mask = self.df.is_unique().map_err(JsPolarsErr::from)?;
        Ok(mask.into_series().into())
    }
    #[napi(catch_unwind)]
    pub fn is_duplicated(&self) -> napi::Result<JsSeries> {
        let mask = self.df.is_duplicated().map_err(JsPolarsErr::from)?;
        Ok(mask.into_series().into())
    }
    #[napi(catch_unwind)]
    pub fn frame_equal(&self, other: &JsDataFrame, null_equal: bool) -> bool {
        if null_equal {
            self.df.equals_missing(&other.df)
        } else {
            self.df.equals(&other.df)
        }
    }
    #[napi(catch_unwind)]
    pub fn groupby(
        &self,
        env: Env,
        by: Vec<String>,
        select: Option<Vec<String>>,
        agg: String,
    ) -> napi::Result<JsDataFrame> {
        match agg.as_str() {
            "groups" => {
                let gb = self.df.group_by(by).map_err(JsPolarsErr::from)?;
                let gb = match select.as_ref() {
                    Some(s) => gb.select(s),
                    None => gb,
                };
                let df = gb.groups().map_err(JsPolarsErr::from)?;
                return Ok(JsDataFrame::reported(df, &env));
            }
            "len" => {
                let by_exprs: Vec<Expr> = by.iter().map(|name| col(name.as_str())).collect();
                let df = self
                    .df
                    .clone()
                    .lazy()
                    .group_by(by_exprs)
                    .agg([polars::prelude::len().alias("len")])
                    .collect()
                    .map_err(JsPolarsErr::from)?;
                return Ok(JsDataFrame::reported(df, &env));
            }
            _ => {}
        }

        let by_exprs: Vec<Expr> = by.iter().map(|name| col(name.as_str())).collect();
        let by_set: HashSet<&str> = by.iter().map(String::as_str).collect();

        let selected_columns = match select {
            Some(columns) => columns,
            None => self
                .df
                .get_column_names_owned()
                .into_iter()
                .map(|name| name.to_string())
                .filter(|name| !by_set.contains(name.as_str()))
                .collect(),
        };

        let agg_name = agg.as_str();
        let agg_exprs: Vec<Expr> = selected_columns
            .iter()
            .map(|name| {
                let expr = col(name.as_str());
                match agg_name {
                    "min" => Ok(expr.min()),
                    "max" => Ok(expr.max()),
                    "mean" => Ok(expr.mean()),
                    "first" => Ok(expr.first()),
                    "last" => Ok(expr.last()),
                    "sum" => Ok(expr.sum()),
                    "n_unique" => Ok(expr.n_unique()),
                    "median" => Ok(expr.median()),
                    _ => Err(PolarsError::ComputeError(
                        format!(
                            "unsupported groupby aggregation '{agg_name}'. supported aggregations: min, max, mean, first, last, sum, n_unique, median, len, groups"
                        )
                        .into(),
                    )),
                }
            })
            .collect::<PolarsResult<Vec<_>>>()
            .map_err(JsPolarsErr::from)?;

        let df = self
            .df
            .clone()
            .lazy()
            .group_by(by_exprs)
            .agg(agg_exprs)
            .collect()
            .map_err(JsPolarsErr::from)?;

        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn pivot(
        &self,
        env: Env,
        values: Vec<String>,
        on: Vec<String>,
        index: Vec<String>,
        aggregate_expr: Wrap<polars::prelude::Expr>,
        maintain_order: bool,
        sort_columns: bool,
        separator: String,
    ) -> napi::Result<JsDataFrame> {
        let pivot_error = |msg: &str, e| napi::Error::from_reason(format!("{}: {}", msg, e));

        let mut on_cols = self
            .df
            .select(&on)
            .map_err(|e| pivot_error("Could not select in pivot", e))?;

        on_cols = on_cols
            .unique_stable(None::<&[String]>, UniqueKeepStrategy::First, None)
            .map_err(|e| pivot_error("Could not get unique values in pivot", e))?;

        if sort_columns {
            on_cols = on_cols
                .sort(
                    &on,
                    SortMultipleOptions::default().with_maintain_order(true),
                )
                .map_err(|e| pivot_error("Could not sort in pivot", e))?;
        }

        self.df
            .clone()
            .lazy()
            .pivot(
                strings_to_selector(on),
                Arc::new(on_cols),
                strings_to_selector(index),
                strings_to_selector(values),
                aggregate_expr.0,
                maintain_order,
                PlSmallStr::from_str(&separator),
                PivotColumnNaming::Auto,
            )
            .collect()
            .map(|df| JsDataFrame::reported(df, &env))
            .map_err(|e| pivot_error("Could not pivot", e))
    }
    #[napi(catch_unwind)]
    pub fn clone(&self, env: Env) -> JsDataFrame {
        JsDataFrame::reported(self.df.clone(), &env)
    }
    #[napi(catch_unwind)]
    pub fn unpivot(
        &self,
        env: Env,
        id_vars: Vec<String>,
        value_vars: Vec<String>,
        variable_name: Option<String>,
        value_name: Option<String>,
    ) -> napi::Result<JsDataFrame> {
        let args = UnpivotArgsIR::new(
            self.df.get_column_names_owned(),
            Some(strings_to_pl_smallstr(value_vars)),
            strings_to_pl_smallstr(id_vars),
            value_name.map(|s| s.into()),
            variable_name.map(|s| s.into()),
        );

        let df = self.df.unpivot2(args).map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn partition_by(
        &self,
        env: Env,
        groups: Vec<String>,
        stable: bool,
        include_key: bool,
    ) -> napi::Result<Vec<JsDataFrame>> {
        let out = if stable {
            self.df.partition_by_stable(groups, include_key)
        } else {
            self.df.partition_by(groups, include_key)
        }
        .map_err(JsPolarsErr::from)?;
        Ok(out
            .into_iter()
            .map(|df| JsDataFrame::reported(df, &env))
            .collect())
    }

    #[napi(catch_unwind)]
    pub fn shift(&self, env: Env, periods: i64) -> JsDataFrame {
        JsDataFrame::reported(self.df.shift(periods), &env)
    }
    #[napi(catch_unwind)]
    pub fn unique(
        &self,
        env: Env,
        subset: Option<Vec<String>>,
        keep: Wrap<UniqueKeepStrategy>,
        maintain_order: bool,
        slice: Option<Wrap<(i64, usize)>>,
    ) -> napi::Result<JsDataFrame> {
        let subset = subset.map(|v| v.iter().map(|x| PlSmallStr::from_str(x.as_str())).collect());
        let df = self
            .df
            .unique_impl(
                maintain_order,
                subset,
                keep.0,
                slice.map(|s| s.0 as (i64, usize)),
            )
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn lazy(&self) -> crate::lazy::dataframe::JsLazyFrame {
        self.df.clone().lazy().into()
    }

    #[napi(catch_unwind)]
    pub fn hmean(&self, null_strategy: Wrap<NullStrategy>) -> napi::Result<Option<JsSeries>> {
        let s = self
            .df
            .mean_horizontal(null_strategy.0)
            .map_err(JsPolarsErr::from)?;
        Ok(s.map(|s| s.take_materialized_series().into()))
    }
    #[napi(catch_unwind)]
    pub fn hmax(&self, env: Env) -> napi::Result<Option<JsSeries>> {
        let s = self.df.max_horizontal().map_err(JsPolarsErr::from)?;
        Ok(s.map(|s| JsSeries::reported(s.take_materialized_series(), &env)))
    }

    #[napi(catch_unwind)]
    pub fn hmin(&self, env: Env) -> napi::Result<Option<JsSeries>> {
        let s = self.df.min_horizontal().map_err(JsPolarsErr::from)?;
        Ok(s.map(|s| JsSeries::reported(s.take_materialized_series(), &env)))
    }

    #[napi(catch_unwind)]
    pub fn hsum(&self, null_strategy: Wrap<NullStrategy>) -> napi::Result<Option<JsSeries>> {
        let s = self
            .df
            .sum_horizontal(null_strategy.0)
            .map_err(JsPolarsErr::from)?;
        Ok(s.map(|s| s.take_materialized_series().into()))
    }
    #[napi(catch_unwind)]
    pub fn to_dummies(
        &self,
        env: Env,
        separator: Option<String>,
        drop_first: bool,
        drop_nulls: bool,
    ) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .to_dummies(separator.as_deref(), drop_first, drop_nulls)
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn null_count(&self, env: Env) -> JsDataFrame {
        let df = self.df.null_count();
        JsDataFrame::reported(df, &env)
    }
    #[napi(catch_unwind)]
    pub fn shrink_to_fit(&mut self) {
        self.df.shrink_to_fit();
    }
    #[napi(catch_unwind)]
    pub fn hash_rows(
        &mut self,
        k0: Wrap<u64>,
        k1: Wrap<u64>,
        k2: Wrap<u64>,
        k3: Wrap<u64>,
    ) -> napi::Result<JsSeries> {
        let seed = PlFixedStateQuality::default().hash_one((k0.0, k1.0, k2.0, k3.0));
        let hb = PlSeedableRandomStateQuality::seed_from_u64(seed);
        let hash = self.df.hash_rows(Some(hb)).map_err(JsPolarsErr::from)?;
        Ok(hash.into_series().into())
    }
    #[napi(catch_unwind)]
    pub fn transpose(
        &mut self,
        env: Env,
        keep_names_as: Option<String>,
        column_names: Option<Either<String, Vec<String>>>,
    ) -> napi::Result<JsDataFrame> {
        let names = column_names.map(|e| match e {
            Either::A(s) => either::Either::Left(s),
            Either::B(v) => either::Either::Right(v),
        });
        let df = self
            .df
            .transpose(keep_names_as.as_deref(), names)
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn sample_n(
        &self,
        env: Env,
        n: &JsSeries,
        with_replacement: bool,
        shuffle: bool,
        seed: Option<i64>,
    ) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .sample_n(
                &n.series,
                with_replacement,
                Some(shuffle),
                seed.map(|s| s as u64),
            )
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn sample_frac(
        &self,
        env: Env,
        frac: &JsSeries,
        with_replacement: bool,
        shuffle: bool,
        seed: Option<i64>,
    ) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .sample_frac(
                &frac.series,
                with_replacement,
                Some(shuffle),
                seed.map(|s| s as u64),
            )
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }

    #[napi(catch_unwind)]
    pub fn upsample(
        &self,
        env: Env,
        by: Vec<String>,
        index_column: String,
        every: String,
        stable: bool,
    ) -> napi::Result<JsDataFrame> {
        let out = if stable {
            self.df
                .upsample_stable(by, &index_column, Duration::parse(&every))
        } else {
            self.df.upsample(by, &index_column, Duration::parse(&every))
        };
        let out = out.map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(out, &env))
    }
    #[napi(catch_unwind)]
    pub fn to_struct(&self, name: String) -> JsSeries {
        let s = self.df.clone().into_struct(PlSmallStr::from_string(name));
        s.into_series().into()
    }
    #[napi(catch_unwind)]
    pub fn unnest(
        &self,
        env: Env,
        names: Vec<String>,
        separator: Option<String>,
    ) -> napi::Result<JsDataFrame> {
        let separator = separator.map_or(None, |s| Some(s));
        let df = self
            .df
            .unnest(names, separator.as_deref())
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn to_row<'a>(&self, idx: f64, env: &'a Env) -> napi::Result<Array<'a>> {
        let idx = idx as i64;

        let idx = if idx < 0 {
            (self.df.height() as i64 + idx) as usize
        } else {
            idx as usize
        };

        let width = self.df.width();
        let mut row = env.create_array(width as u32)?;
        for (i, col) in self.df.columns().iter().enumerate() {
            let val = col.get(idx);
            row.set(i as u32, Wrap(val.unwrap()))?;
        }
        Ok(row)
    }

    #[napi(catch_unwind)]
    pub fn to_rows<'a>(&self, env: &'a Env) -> napi::Result<Array<'a>> {
        let (height, width) = self.df.shape();

        let mut rows = env.create_array(height as u32)?;
        for idx in 0..height {
            let mut row = env.create_array(width as u32)?;
            for (i, col) in self.df.columns().iter().enumerate() {
                let val = col.get(idx);
                row.set(i as u32, Wrap(val.unwrap()))?;
            }
            rows.set(idx as u32, row)?;
        }
        Ok(rows)
    }
    #[napi]
    pub fn to_row_obj<'a>(&self, idx: Either<i64, f64>, env: &'a Env) -> napi::Result<Object<'a>> {
        let idx = match idx {
            Either::A(a) => a,
            Either::B(b) => b as i64,
        };

        let idx = if idx < 0 {
            (self.df.height() as i64 + idx) as usize
        } else {
            idx as usize
        };

        let mut row = Object::new(&env)?;

        for col in self.df.columns() {
            let key = col.name();
            let val = col.get(idx);
            row.set(key, Wrap(val.unwrap()))?;
        }
        Ok(row)
    }
    #[napi(catch_unwind)]
    pub fn to_objects<'a>(&self, env: &'a Env) -> napi::Result<Array<'a>> {
        let (height, _) = self.df.shape();

        let mut rows = env.create_array(height as u32)?;
        for idx in 0..height {
            let mut row = Object::new(&env)?;
            for col in self.df.columns() {
                let key = col.name();
                let val = col.get(idx);
                row.set(key, Wrap(val.unwrap()))?;
            }
            rows.set(idx as u32, row)?;
        }
        Ok(rows)
    }
    #[napi(catch_unwind)]
    pub fn with_row_index(
        &self,
        env: Env,
        name: String,
        offset: Option<IdxSize>,
    ) -> napi::Result<JsDataFrame> {
        let df = self
            .df
            .with_row_index(PlSmallStr::from_string(name), offset)
            .map_err(JsPolarsErr::from)?;
        Ok(JsDataFrame::reported(df, &env))
    }
    #[napi(catch_unwind)]
    pub fn write_csv(
        &mut self,
        path_or_buffer: Unknown,
        options: Wrap<CsvWriterOptions>,
        env: Env,
    ) -> napi::Result<()> {
        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;

                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                CsvWriter::new(f)
                    .include_bom(options.0.include_bom)
                    .include_header(options.0.include_header)
                    .with_separator(options.0.serialize_options.separator)
                    .with_line_terminator(options.0.serialize_options.line_terminator.clone())
                    .with_batch_size(options.0.batch_size)
                    .with_datetime_format(options.0.serialize_options.datetime_format.clone())
                    .with_date_format(options.0.serialize_options.date_format.clone())
                    .with_time_format(options.0.serialize_options.time_format.clone())
                    .with_float_precision(options.0.serialize_options.float_precision)
                    .with_null_value(options.0.serialize_options.null.clone())
                    .with_quote_char(options.0.serialize_options.quote_char)
                    .with_quote_style(options.0.serialize_options.quote_style)
                    .with_float_scientific(options.0.serialize_options.float_scientific)
                    .with_decimal_comma(options.0.serialize_options.decimal_comma)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: napi::bindgen_prelude::Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };

                CsvWriter::new(writeable)
                    .include_bom(options.0.include_bom)
                    .include_header(options.0.include_header)
                    .with_separator(options.0.serialize_options.separator)
                    .with_line_terminator(options.0.serialize_options.line_terminator.clone())
                    .with_batch_size(options.0.batch_size)
                    .with_datetime_format(options.0.serialize_options.datetime_format.clone())
                    .with_date_format(options.0.serialize_options.date_format.clone())
                    .with_time_format(options.0.serialize_options.time_format.clone())
                    .with_float_precision(options.0.serialize_options.float_precision)
                    .with_null_value(options.0.serialize_options.null.clone())
                    .with_quote_char(options.0.serialize_options.quote_char)
                    .with_quote_style(options.0.serialize_options.quote_style)
                    .with_float_scientific(options.0.serialize_options.float_scientific)
                    .with_decimal_comma(options.0.serialize_options.decimal_comma)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            _ => panic!(),
        };
        Ok(())
    }

    #[napi(catch_unwind)]
    pub fn write_parquet(
        &mut self,
        path_or_buffer: Unknown,
        compression: Wrap<ParquetCompression>,
        env: Env,
    ) -> napi::Result<()> {
        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;

                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                ParquetWriter::new(f)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };

                ParquetWriter::new(writeable)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            _ => panic!(),
        };
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn write_ipc(
        &mut self,
        path_or_buffer: Unknown,
        compression: Wrap<Option<IpcCompression>>,
        env: Env,
    ) -> napi::Result<()> {
        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;
                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                IpcWriter::new(f)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };
                IpcWriter::new(writeable)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            _ => panic!(),
        };
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn write_ipc_stream(
        &mut self,
        path_or_buffer: Unknown,
        compression: Wrap<Option<IpcCompression>>,
        env: Env,
    ) -> napi::Result<()> {
        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;
                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                IpcStreamWriter::new(f)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };
                IpcStreamWriter::new(writeable)
                    .with_compression(compression.0)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            _ => panic!(),
        };
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn write_json(
        &mut self,
        path_or_buffer: Unknown,
        options: WriteJsonOptions,
        env: Env,
    ) -> napi::Result<()> {
        let json_format = options.format;
        let json_format = match json_format.as_ref() {
            "json" => JsonFormat::Json,
            "lines" => JsonFormat::JsonLines,
            _ => {
                return Err(napi::Error::from_reason(
                    "format must be 'json' or `lines'".to_owned(),
                ))
            }
        };

        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;
                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                JsonWriter::new(f)
                    .with_json_format(json_format)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };
                JsonWriter::new(writeable)
                    .with_json_format(json_format)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)
                    .unwrap()
            }
            _ => panic!(),
        };
        Ok(())
    }
    #[napi(catch_unwind)]
    pub fn write_avro(
        &mut self,
        path_or_buffer: Unknown,
        compression: String,
        env: Env,
    ) -> napi::Result<()> {
        use polars::io::avro::{AvroCompression, AvroWriter};
        let compression = match compression.as_ref() {
            "uncompressed" => None,
            "snappy" => Some(AvroCompression::Snappy),
            "deflate" => Some(AvroCompression::Deflate),
            s => return Err(JsPolarsErr::Other(format!("compression {} not supported", s)).into()),
        };

        match path_or_buffer.get_type()? {
            ValueType::String => {
                let path: napi::JsString = unsafe { path_or_buffer.cast()? };
                let path = path.into_utf8()?.into_owned()?;
                let f = std::fs::File::create(path).unwrap();
                let f = BufWriter::new(f);
                AvroWriter::new(f)
                    .with_compression(compression)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            ValueType::Object => {
                let inner: Object = unsafe { path_or_buffer.cast()? };
                let writeable = JsWriteStream { inner, env: &env };

                AvroWriter::new(writeable)
                    .with_compression(compression)
                    .finish(&mut self.df)
                    .map_err(JsPolarsErr::from)?;
            }
            _ => panic!(),
        };
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum InferredType {
    Exact(DataType),
    /// Non-negative BigInt in `0..=i64::MAX`: defaults to `UInt64`,
    /// but widens to `Int64` when combined with negative BigInts (`Int64`).
    NonNegI64BigInt,
    List(Box<InferredType>),
    Struct(Vec<(PlSmallStr, InferredType)>),
}

fn resolve_bigint_group<'a>(types: impl Iterator<Item = &'a InferredType>) -> Option<DataType> {
    let mut has_i64 = false;
    let mut has_large_u64 = false;
    for t in types {
        match t {
            InferredType::Exact(DataType::Int64) => has_i64 = true,
            InferredType::Exact(DataType::UInt64) => has_large_u64 = true,
            InferredType::NonNegI64BigInt => {}
            _ => return None,
        }
    }
    if has_i64 && has_large_u64 {
        // No single integer type can represent both; avoid lossy Float64 widening.
        Some(DataType::String)
    } else if has_i64 {
        Some(DataType::Int64)
    } else {
        Some(DataType::UInt64)
    }
}

fn resolve_inferred_list_elem(elems: &[InferredType]) -> InferredType {
    let non_null: Vec<&InferredType> = elems
        .iter()
        .filter(|t| !matches!(t, InferredType::Exact(DataType::Null)))
        .collect();
    if non_null.is_empty() {
        return InferredType::Exact(DataType::Null);
    }
    if non_null
        .iter()
        .all(|t| matches!(t, InferredType::NonNegI64BigInt))
    {
        return InferredType::NonNegI64BigInt;
    }
    if let Some(dt) = resolve_bigint_group(non_null.iter().copied()) {
        return InferredType::Exact(dt);
    }
    InferredType::Exact(resolve_inferred_types(elems))
}

fn inferred_to_default_dtype(t: &InferredType) -> DataType {
    match t {
        InferredType::Exact(dt) => dt.clone(),
        InferredType::NonNegI64BigInt => DataType::UInt64,
        InferredType::List(inner) => {
            DataType::List(Box::new(inferred_to_default_dtype(inner.as_ref())))
        }
        InferredType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|(k, v)| Field::new(k.clone(), inferred_to_default_dtype(v)))
                .collect(),
        ),
    }
}

fn resolve_inferred_types(types: &[InferredType]) -> DataType {
    let non_null: Vec<&InferredType> = types
        .iter()
        .filter(|t| !matches!(t, InferredType::Exact(DataType::Null)))
        .collect();
    if non_null.is_empty() {
        return DataType::Null;
    }

    if non_null.iter().all(|t| matches!(t, InferredType::List(_))) {
        let inner: Vec<InferredType> = non_null
            .iter()
            .filter_map(|t| match t {
                InferredType::List(inner) => Some((**inner).clone()),
                _ => None,
            })
            .collect();
        return DataType::List(Box::new(resolve_inferred_types(&inner)));
    }

    if non_null
        .iter()
        .all(|t| matches!(t, InferredType::Struct(_)))
    {
        let mut field_map: PlIndexMap<PlSmallStr, Vec<InferredType>> = PlIndexMap::default();
        for t in &non_null {
            if let InferredType::Struct(fields) = t {
                for (name, ft) in fields {
                    field_map.entry(name.clone()).or_default().push(ft.clone());
                }
            }
        }
        let fields = field_map
            .into_iter()
            .map(|(name, fts)| Field::new(name, resolve_inferred_types(&fts)))
            .collect();
        return DataType::Struct(fields);
    }

    if let Some(dt) = resolve_bigint_group(non_null.iter().copied()) {
        return dt;
    }

    let mut unique: Vec<DataType> = Vec::new();
    for t in non_null {
        let dt = inferred_to_default_dtype(t);
        if !unique.contains(&dt) {
            unique.push(dt);
        }
    }

    let mut acc = unique[0].clone();
    for dt in unique.iter().skip(1) {
        acc = try_get_supertype(&acc, dt).unwrap_or(DataType::String);
    }
    acc
}

fn infer_rows_schema(rows: &Array, infer_schema_length: usize) -> Schema {
    let mut columns: PlIndexMap<PlSmallStr, Vec<InferredType>> = PlIndexMap::default();
    let len = std::cmp::min(infer_schema_length, rows.len() as usize);
    for idx in 0..len {
        let Some(unknown) = rows.get::<Unknown>(idx as u32).ok().flatten() else {
            continue;
        };
        if unknown.get_type().ok() != Some(ValueType::Object) {
            continue;
        }
        let Ok(obj) = (unsafe { unknown.cast::<Object>() }) else {
            continue;
        };
        let keys = Object::keys(&obj).unwrap_or_default();
        for key in keys {
            let value = obj.get::<napi::Unknown>(&key).unwrap_or(None);
            columns
                .entry(PlSmallStr::from_string(key))
                .or_default()
                .push(infer_value_type(value));
        }
    }
    Schema::from_iter(
        columns
            .into_iter()
            .map(|(name, types)| Field::new(name, resolve_inferred_types(&types))),
    )
}

fn infer_value_type(value: Option<Unknown>) -> InferredType {
    match value {
        Some(val) => {
            let ty = val.get_type().unwrap();
            match ty {
                ValueType::Boolean => InferredType::Exact(DataType::Boolean),
                ValueType::Number => InferredType::Exact(DataType::Float64),
                ValueType::BigInt => {
                    let big: BigInt = unsafe { val.cast().unwrap() };
                    if big.sign_bit {
                        InferredType::Exact(DataType::Int64)
                    } else if big.words.len() == 1 && big.words[0] <= i64::MAX as u64 {
                        InferredType::NonNegI64BigInt
                    } else {
                        InferredType::Exact(DataType::UInt64)
                    }
                }
                ValueType::String => InferredType::Exact(DataType::String),
                ValueType::Object => {
                    if val.is_array().unwrap() {
                        let arr: Object = unsafe { val.cast().expect("REASON") };
                        let len = arr.get_array_length().unwrap();
                        if len == 0 {
                            InferredType::List(Box::new(InferredType::Exact(DataType::Null)))
                        } else {
                            // dont compare too many items, as it could be expensive
                            let max_take = std::cmp::min(len as usize, 10);
                            let mut elems: Vec<InferredType> = Vec::with_capacity(max_take);

                            for idx in 0..max_take {
                                let item: Option<napi::Unknown> = arr.get_element(idx as u32).ok();
                                elems.push(infer_value_type(item));
                            }
                            let inner = resolve_inferred_list_elem(&elems);

                            InferredType::List(Box::new(inner))
                        }
                    } else if val.is_date().unwrap() {
                        InferredType::Exact(DataType::Datetime(TimeUnit::Milliseconds, None))
                    } else {
                        let inner_val: Object = unsafe { val.cast().expect("REASON") };
                        let inner_keys = Object::keys(&inner_val).unwrap();
                        let mut fldvec: Vec<(PlSmallStr, InferredType)> =
                            Vec::with_capacity(inner_keys.len());

                        for key in inner_keys {
                            let inner_v = inner_val.get::<napi::Unknown>(&key).unwrap();
                            fldvec.push((PlSmallStr::from_string(key), infer_value_type(inner_v)));
                        }
                        InferredType::Struct(fldvec)
                    }
                }
                _ => InferredType::Exact(DataType::Null),
            }
        }
        None => InferredType::Exact(DataType::Null),
    }
}

fn coerce_js_anyvalue<'a>(val: Unknown, dtype: DataType, env: Env) -> JsResult<AnyValue<'a>> {
    use DataType::*;
    let vtype = val.get_type().unwrap();
    match (vtype, dtype) {
        (ValueType::Null | ValueType::Undefined | ValueType::Unknown, _) => Ok(AnyValue::Null),
        (ValueType::String, String) => AnyValue::from_js(val),
        (_, String) => {
            let s = val.coerce_to_string()?.into_unknown(&env);
            AnyValue::from_js(s?)
        }
        (ValueType::Boolean, Boolean) => bool::from_js(val).map(AnyValue::Boolean),
        (_, Boolean) => val.coerce_to_bool().map(|b| {
            let b: bool = b.try_into().unwrap();
            AnyValue::Boolean(b)
        }),
        (ValueType::BigInt | ValueType::Number, UInt64) => u64::from_js(val).map(AnyValue::UInt64),
        (_, UInt64) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int64().unwrap();
            AnyValue::UInt64(n as u64)
        }),
        (ValueType::BigInt | ValueType::Number, Int64) => i64::from_js(val).map(AnyValue::Int64),
        (_, Int64) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int64().unwrap();
            AnyValue::Int64(n)
        }),
        (ValueType::Number, Float64) => f64::from_js(val).map(AnyValue::Float64),
        (ValueType::BigInt, Float64) => {
            let big: BigInt = unsafe { val.cast()? };
            Ok(AnyValue::Float64(bigint_to_f64(&big)))
        }
        (_, Float64) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_double().unwrap();
            AnyValue::Float64(n)
        }),
        (ValueType::Number, Float32) => f32::from_js(val).map(AnyValue::Float32),
        (ValueType::BigInt, Float32) => {
            let big: BigInt = unsafe { val.cast()? };
            Ok(AnyValue::Float32(bigint_to_f64(&big) as f32))
        }
        (_, Float32) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_double().unwrap();
            AnyValue::Float32(n as f32)
        }),
        (ValueType::Number, Int32) => i32::from_js(val).map(AnyValue::Int32),
        (_, Int32) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int32().unwrap();
            AnyValue::Int32(n)
        }),
        (ValueType::Number, UInt32) => u32::from_js(val).map(AnyValue::UInt32),
        (_, UInt32) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_uint32().unwrap();
            AnyValue::UInt32(n)
        }),
        (ValueType::Number, Int16) => i16::from_js(val).map(AnyValue::Int16),
        (_, Int16) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int32().unwrap();
            AnyValue::Int16(n as i16)
        }),
        (ValueType::Number, UInt16) => u16::from_js(val).map(AnyValue::UInt16),
        (_, UInt16) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_uint32().unwrap();
            AnyValue::UInt16(n as u16)
        }),
        (ValueType::Number, Int8) => i8::from_js(val).map(AnyValue::Int8),
        (_, Int8) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int32().unwrap();
            AnyValue::Int8(n as i8)
        }),
        (ValueType::Number, UInt8) => u8::from_js(val).map(AnyValue::UInt8),
        (_, UInt8) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_uint32().unwrap();
            AnyValue::UInt8(n as u8)
        }),
        (ValueType::Number, Date) => i32::from_js(val).map(AnyValue::Date),
        (_, Date) => val.coerce_to_number().map(|js_num| {
            let n = js_num.get_int32().unwrap();
            AnyValue::Date(n)
        }),
        (ValueType::BigInt | ValueType::Number, Datetime(_, _)) => {
            i64::from_js(val).map(|d| AnyValue::Datetime(d, TimeUnit::Milliseconds, None))
        }
        (ValueType::Object, DataType::Datetime(_, _)) => {
            if val.is_date()? {
                let d: napi::JsDate = unsafe { val.cast()? };
                Ok(match js_date_to_ms(&d)? {
                    Some(d) => AnyValue::Datetime(d, TimeUnit::Milliseconds, None),
                    None => AnyValue::Null,
                })
            } else {
                Ok(AnyValue::Null)
            }
        }
        (ValueType::Object, DataType::List(inner)) => {
            let s = val.to_series("");
            let s = if s.dtype() == &*inner {
                s
            } else if s.dtype() == &DataType::Int64 && *inner == DataType::UInt64 {
                s.strict_cast(&inner).map_err(JsPolarsErr::from)?
            } else {
                s.cast(&inner).map_err(JsPolarsErr::from)?
            };
            Ok(AnyValue::List(s))
        }
        (ValueType::Object, DataType::Struct(fields)) => {
            let number_of_fields: i8 = fields.len().try_into().map_err(|e| {
                napi::Error::from_reason(format!(
                    "the number of `fields` cannot be larger than i8::MAX {e:?}"
                ))
            })?;

            let inner_val: napi::bindgen_prelude::Object = unsafe { val.cast()? };
            let mut val_vec: Vec<polars::prelude::AnyValue<'_>> =
                Vec::with_capacity(number_of_fields as usize);
            for fld in &fields {
                let vv = match inner_val.get::<napi::Unknown>(&fld.name)? {
                    Some(single_val) => coerce_js_anyvalue(single_val, fld.dtype.clone(), env)?,
                    None => AnyValue::Null,
                };
                val_vec.push(vv);
            }

            Ok(AnyValue::StructOwned(Box::new((val_vec, fields))))
        }
        _ => Ok(AnyValue::Null),
    }
}
