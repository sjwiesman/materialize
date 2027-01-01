// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
//! Choosing what a program sees of a collection's columns.
//!
//! Text and JSON are what SQL makes of the same column with `::text` and `to_jsonb`.

use std::collections::BTreeMap;

use anyhow::{anyhow, bail};
use itertools::Itertools;
use mz_expr::EvalError;
use mz_expr::func::stringify_datum;
use mz_repr::adt::array::ArrayDimension;
use mz_repr::adt::jsonb::JsonbRef;
use mz_repr::adt::numeric::{Numeric, munge_numeric};
use mz_repr::{Datum, RelationDesc, Row, RowPacker, SqlColumnType, SqlScalarType, strconv};

use crate::field::Kind;
use crate::value;

/// Stands for all columns together, as an object.
const WHOLE_ROW: &str = "*";

#[derive(Clone, Debug)]
enum Field {
    Column(usize),
    Text(usize),
    Json(usize),
    /// What is at a path into a column.
    Values(usize, Vec<String>, Kind),
    Row,
}

/// Turns rows of a collection into the rows that a program sees.
#[derive(Clone, Debug)]
pub struct Projection {
    source: RelationDesc,
    fields: Vec<Field>,
}

impl Projection {
    /// Takes the name and type of each column, or every column as it is. Also describes the result.
    pub fn new(
        source: &RelationDesc,
        columns: Option<&Vec<(String, String)>>,
    ) -> Result<(Self, RelationDesc), anyhow::Error> {
        let fields = match columns {
            None => (0..source.arity()).map(Field::Column).collect(),
            Some(columns) => {
                if let Some(name) = source.iter_names().duplicates().next() {
                    bail!("the relation has more than one column {name}");
                }
                let fields = columns.iter().map(|(name, typ)| field(source, name, typ));
                fields.collect::<Result<Vec<_>, _>>()?
            }
        };
        let mut desc = RelationDesc::builder();
        for field in &fields {
            let (name, typ) = match field {
                Field::Column(i) => {
                    let typ = source.typ().column_types[*i].clone();
                    // A list may hold nulls, and its shape has no place for them.
                    let list = matches!(typ.scalar_type, SqlScalarType::List { .. });
                    if list || value::column_shape(&typ).is_none() {
                        bail!(
                            "column {} has type {:?}, which a program can only have as text or json",
                            source.get_name(*i),
                            typ.scalar_type
                        );
                    }
                    (source.get_name(*i).clone(), typ)
                }
                Field::Text(i) | Field::Json(i) => {
                    let nullable = source.typ().column_types[*i].nullable;
                    let typ = SqlScalarType::String.nullable(nullable);
                    (source.get_name(*i).clone(), typ)
                }
                Field::Values(i, _, kind) => (
                    source.get_name(*i).clone(),
                    kind.list_type().nullable(false),
                ),
                Field::Row => (WHOLE_ROW.into(), SqlScalarType::String.nullable(false)),
            };
            desc = desc.with_column(name, typ);
        }
        let source = source.clone();
        Ok((Projection { source, fields }, desc.finish()))
    }

    pub fn apply(&self, row: &Row) -> Result<Row, EvalError> {
        let datums = row.unpack();
        let mut out = Row::default();
        let mut packer = out.packer();
        for field in &self.fields {
            match *field {
                Field::Values(i, ref path, ref kind) => {
                    let typ = &self.source.typ().column_types[i].scalar_type;
                    let mut json = Row::default();
                    push_json(&mut json.packer(), datums[i], typ)?;
                    kind.pack(json.unpack_first(), path, &mut packer);
                }
                Field::Column(i) => packer.push(datums[i]),
                Field::Text(i) | Field::Json(i) if datums[i].is_null() => packer.push(Datum::Null),
                Field::Text(i) => {
                    let text = text(datums[i], &self.source.typ().column_types[i].scalar_type)?;
                    packer.push(Datum::String(&text));
                }
                Field::Json(i) => {
                    let typ = &self.source.typ().column_types[i].scalar_type;
                    let json = json(|packer| push_json(packer, datums[i], typ))?;
                    packer.push(Datum::String(&json));
                }
                Field::Row => {
                    let columns = self.source.iter().zip_eq(datums.iter().copied());
                    let columns = columns.map(|((name, typ), datum)| (name.as_str(), typ, datum));
                    let json = json(|packer| push_object(packer, columns))?;
                    packer.push(Datum::String(&json));
                }
            }
        }
        Ok(out)
    }
}

fn field(source: &RelationDesc, name: &str, typ: &str) -> Result<Field, anyhow::Error> {
    use SqlScalarType::{Int16, Int32, Int64};
    // An analyzer can depend on the case of its definition.
    let values = Kind::parse(typ);
    let typ = typ.to_lowercase();
    if name == WHOLE_ROW {
        if typ != "json" {
            bail!("the whole row {WHOLE_ROW} can only be json");
        }
        return Ok(Field::Row);
    }
    if let Some(kind) = values {
        let kind = kind.map_err(|e| anyhow!("column {name}: {e}"))?;
        // A column can have dots in its name, so the longest one that exists wins.
        let ends = name.rmatch_indices('.').map(|(i, _)| i);
        let found = std::iter::once(name.len()).chain(ends).find_map(|end| {
            let (i, _) = source.get_by_name(&name[..end].into())?;
            let path = name[end..].split('.').skip(1).map(String::from);
            let kind = kind.clone().within(name[..end].split('.').count());
            Some(Field::Values(i, path.collect(), kind))
        });
        return found.ok_or_else(|| anyhow!("the relation has no column {name}"));
    }
    let (i, actual) = source
        .get_by_name(&name.into())
        .ok_or_else(|| anyhow!("the relation has no column {name}"))?;
    match typ.as_str() {
        "text" => return Ok(Field::Text(i)),
        "json" => return Ok(Field::Json(i)),
        _ => (),
    }
    let actual = &actual.scalar_type;
    match value::scalar_type(&typ) {
        Some(typ) if typ == *actual => Ok(Field::Column(i)),
        // A program has one type for all of these.
        Some(Int16 | Int32 | Int64) if matches!(actual, Int16 | Int32 | Int64) => {
            Ok(Field::Column(i))
        }
        _ => bail!("column {name} has type {actual:?} and not {typ}"),
    }
}

fn text(datum: Datum<'_>, typ: &SqlScalarType) -> Result<String, EvalError> {
    // Unlike a cast, the function below abbreviates booleans and pads `char(n)`.
    match datum {
        Datum::True => return Ok("true".into()),
        Datum::False => return Ok("false".into()),
        Datum::String(text) => return Ok(text.into()),
        _ => (),
    }
    let mut text = String::new();
    stringify_datum(&mut text, datum, typ)?;
    Ok(text)
}

fn json(
    push: impl FnOnce(&mut RowPacker<'_>) -> Result<(), EvalError>,
) -> Result<String, EvalError> {
    let mut row = Row::default();
    push(&mut row.packer())?;
    let mut text = String::new();
    strconv::format_jsonb(&mut text, JsonbRef::from_datum(row.unpack_first()));
    Ok(text)
}

fn push_json(
    packer: &mut RowPacker<'_>,
    datum: Datum<'_>,
    typ: &SqlScalarType,
) -> Result<(), EvalError> {
    let number = match datum {
        Datum::Null => {
            packer.push(Datum::JsonNull);
            return Ok(());
        }
        Datum::Int16(x) => Some(Numeric::from(i32::from(x))),
        Datum::Int32(x) => Some(Numeric::from(x)),
        Datum::Int64(x) => Some(Numeric::from(x)),
        Datum::UInt16(x) => Some(Numeric::from(u32::from(x))),
        // The other types with this representation are names.
        Datum::UInt32(x) if *typ == SqlScalarType::UInt32 => Some(Numeric::from(x)),
        Datum::UInt64(x) => Some(Numeric::from(x)),
        Datum::Float32(x) => Some(Numeric::from(*x)),
        Datum::Float64(x) => Some(Numeric::from(*x)),
        Datum::Numeric(x) => Some(x.into_inner()),
        _ => None,
    };
    if let Some(mut number) = number {
        if number.is_finite() && munge_numeric(&mut number).is_ok() {
            packer.push(Datum::from(number));
            return Ok(());
        }
        // `jsonb` has no such number, so it becomes a string.
    }
    match typ {
        SqlScalarType::Bool | SqlScalarType::Jsonb => packer.push(datum),
        SqlScalarType::Record { fields, .. } => {
            let fields = fields.iter().zip_eq(datum.unwrap_list().iter());
            let fields = fields.map(|((name, typ), datum)| (name.as_str(), typ, datum));
            push_object(packer, fields)?;
        }
        SqlScalarType::List { element_type, .. } => {
            packer.push_list_with(|packer| {
                let mut elements = datum.unwrap_list().iter();
                elements.try_for_each(|element| push_json(packer, element, element_type))
            })?;
        }
        SqlScalarType::Array(element_type) => {
            let array = datum.unwrap_array();
            let dims: Vec<_> = array.dims().into_iter().collect();
            let mut elements = array.elements().iter();
            push_array(packer, &mut elements, &dims, element_type)?;
        }
        typ => packer.push(Datum::String(&text(datum, typ)?)),
    }
    Ok(())
}

fn push_array<'a>(
    packer: &mut RowPacker<'_>,
    elements: &mut impl Iterator<Item = Datum<'a>>,
    dims: &[ArrayDimension],
    typ: &SqlScalarType,
) -> Result<(), EvalError> {
    packer.push_list_with(|packer| {
        let Some((dim, rest)) = dims.split_first() else {
            return Ok(());
        };
        for _ in 0..dim.length {
            if rest.is_empty() {
                let element = elements.next().expect("as many as the dimensions say");
                push_json(packer, element, typ)?;
            } else {
                push_array(packer, elements, rest, typ)?;
            }
        }
        Ok(())
    })
}

fn push_object<'a>(
    packer: &mut RowPacker<'_>,
    fields: impl Iterator<Item = (&'a str, &'a SqlColumnType, Datum<'a>)>,
) -> Result<(), EvalError> {
    // A dict needs its keys in order.
    let fields: BTreeMap<_, _> = fields
        .map(|(name, typ, datum)| (name, (typ, datum)))
        .collect();
    packer.push_dict_with(|packer| {
        for (name, (typ, datum)) in fields {
            packer.push(Datum::String(name));
            push_json(packer, datum, &typ.scalar_type)?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use corgi::Shape;

    use super::*;
    use crate::value::RowCodec;

    fn columns(columns: &[(&str, &str)]) -> Vec<(String, String)> {
        let columns = columns.iter();
        columns
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }

    fn source() -> RelationDesc {
        RelationDesc::builder()
            .with_column("side", SqlScalarType::String.nullable(false))
            .with_column("price", SqlScalarType::Int32.nullable(true))
            .with_column("day", SqlScalarType::Date.nullable(true))
            .with_column("live", SqlScalarType::Bool.nullable(false))
            .with_column("rate", SqlScalarType::Float64.nullable(false))
            .with_column("extra", SqlScalarType::Jsonb.nullable(true))
            .finish()
    }

    #[mz_ore::test]
    fn columns_become_text_and_json() {
        let source = source();
        let chosen = columns(&[
            ("live", "text"),
            ("price", "bigint"),
            ("day", "text"),
            ("side", "json"),
            ("extra", "json"),
            ("*", "json"),
        ]);
        let (projection, desc) = Projection::new(&source, Some(&chosen)).unwrap();
        let nullable: Vec<_> = desc.iter_types().map(|typ| typ.nullable).collect();
        assert_eq!(nullable, [false, true, true, false, true, false]);

        let day = mz_repr::adt::date::Date::from_pg_epoch(1).unwrap();
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.extend([
            Datum::String("a\"b"),
            Datum::Int32(7),
            Datum::Date(day),
            Datum::True,
            Datum::from(f64::NAN),
        ]);
        packer.push_list([Datum::from(Numeric::from(1)), Datum::JsonNull]);
        let whole = concat!(
            r#"{"day":"2000-01-02","extra":[1,null],"live":true,"price":7,"#,
            r#""rate":"NaN","side":"a\"b"}"#
        );
        assert_eq!(
            projection.apply(&row).unwrap().unpack(),
            [
                Datum::String("true"),
                Datum::Int32(7),
                Datum::String("2000-01-02"),
                Datum::String(r#""a\"b""#),
                Datum::String("[1,null]"),
                Datum::String(whole),
            ]
        );

        let row = Row::pack_slice(&[
            Datum::String("x"),
            Datum::Null,
            Datum::Null,
            Datum::False,
            Datum::from(1.5),
            Datum::Null,
        ]);
        let whole = r#"{"day":null,"extra":null,"live":false,"price":null,"rate":1.5,"side":"x"}"#;
        assert_eq!(
            projection.apply(&row).unwrap().unpack(),
            [
                Datum::String("false"),
                Datum::Null,
                Datum::Null,
                Datum::String(r#""x""#),
                Datum::Null,
                Datum::String(whole),
            ]
        );
    }

    #[mz_ore::test]
    fn nested_values_are_below_a_column() {
        let nested = r#"{"values": "longs", "nested": 1}"#;
        let deeper = r#"{"values": "longs", "nested": 2}"#;
        let chosen = columns(&[
            ("extra.n", nested),
            ("extra.b.c", deeper),
            ("extra.b", r#"{"values": {"parents": 1}}"#),
        ]);
        let (projection, _) = Projection::new(&source(), Some(&chosen)).unwrap();
        let extra: mz_repr::adt::jsonb::Jsonb =
            r#"[{"b": {"c": 1}}, {"n": 2, "b": [{}, {"c": 3}]}]"#
                .parse()
                .unwrap();
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.extend([Datum::String("x"), Datum::Null, Datum::Null, Datum::True]);
        packer.extend([Datum::from(1.5), extra.as_ref().into_datum()]);
        let row = projection.apply(&row).unwrap();
        let lists = |datum: Datum| -> Vec<Vec<i64>> {
            let lists = datum.unwrap_list().iter();
            lists
                .map(|list| {
                    list.unwrap_list()
                        .iter()
                        .map(|x| x.unwrap_int64())
                        .collect()
                })
                .collect()
        };
        let datums = row.unpack();
        assert_eq!(lists(datums[0]), [vec![], vec![2]]);
        assert_eq!(lists(datums[1]), [vec![1], vec![], vec![3]]);
        let parents = datums[2].unwrap_list().iter().map(|x| x.unwrap_int64());
        assert_eq!(parents.collect::<Vec<_>>(), [0, 1, 1]);
    }

    #[mz_ore::test]
    fn an_optional_field_fits_a_column_without_nulls() {
        let int = Shape::Int;
        let optional = Shape::Sum(vec![Shape::Unit, Shape::Int]);
        let chosen = columns(&[("live", "boolean"), ("price", "bigint")]);
        let input = |key: &Shape, val: &Shape| {
            RowCodec::input(&source(), Some(&chosen), &(key.clone(), val.clone()))
        };
        assert!(input(&int, &optional).is_ok());
        // A program has to say what it does with a null.
        assert!(input(&int, &int).is_err());

        let mut row = Row::default();
        let mut packer = row.packer();
        packer.extend([Datum::String("x"), Datum::Null, Datum::Null, Datum::True]);
        packer.extend([Datum::from(1.5), Datum::Null]);
        let encoded = input(&optional, &optional).unwrap().encode(&row).unwrap();
        assert_eq!(
            (&encoded.key[..], &encoded.val[..]),
            (&[1, 2][..], &[0, 0][..])
        );
    }

    #[mz_ore::test]
    fn impossible_columns_are_errors() {
        let source = source();
        let error = |columns: Option<&Vec<_>>| {
            let error = Projection::new(&source, columns).unwrap_err();
            error.to_string()
        };
        assert!(error(None).contains("only have as text or json"));
        for (name, typ, expected) in [
            ("nope", "text", "no column nope"),
            ("side", "bigint", "has type String and not bigint"),
            ("*", "text", "can only be json"),
        ] {
            let error = error(Some(&columns(&[(name, typ)])));
            assert!(error.contains(expected), "{error}");
        }
    }
}
