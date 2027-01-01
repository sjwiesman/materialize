// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads of an index that come before a search, since its query depends on them.

use std::collections::BTreeMap;

use serde_json::Value as Json;

use crate::compile::{Builder, posting};
use crate::error::Result;
use crate::host::Host;
use crate::mapping::Index;
use crate::page::rows;
use crate::program::{BLOCKS, FREQUENCY, STATS};
use crate::search;
use crate::value::{Answer, Value};

/// One of the indexes at one time.
#[derive(Clone, Copy, Debug)]
pub struct Reader<'a> {
    pub host: &'a Host,
    pub number: usize,
    pub index: &'a Index,
    pub at: Option<u64>,
}

/// How often a term is there.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Frequency {
    pub documents: i64,
    pub occurrences: i64,
}

/// What an index has in one field.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Size {
    pub occurrences: i64,
    pub terms: i64,
}

/// A field with a term.
pub type Term = (usize, String);

impl<'a> Reader<'a> {
    pub fn builder(&self) -> Builder<'a> {
        Builder::new(self.number, self.index)
    }

    pub async fn ask(&self, builder: Builder<'a>) -> Result<Answer> {
        let answer = self.host.query(&builder.finish(self.at)).await?;
        search::check_conflicts(self.index, &answer)?;
        Ok(answer)
    }

    /// The sources of documents by their `_id`.
    pub async fn documents(&self, ids: &[String]) -> Result<BTreeMap<String, Json>> {
        let mut builder = self.builder();
        let ids = ids
            .iter()
            .map(|id| (Value::from(id.as_str()), Value::unit()));
        let wanted = builder.param("(List(int), ())", ids);
        let docs = builder.docs();
        builder.output(
            "docs",
            "(int, (List(int), List(int)))",
            format!(
                "{wanted} | map((id, _) -> (id hash, ())) \
                 | join({docs}, (d, (_, doc)) -> (d, doc))"
            ),
        );
        builder.conflicts();
        let answer = self.ask(builder).await?;
        let mut found = BTreeMap::new();
        for (_, row, _) in rows(&answer, "docs") {
            let [id, source] = row.fields()?;
            let source = crate::source::parse(self.index, source.text()?)?;
            found.insert(id.text()?.to_string(), source);
        }
        Ok(found)
    }

    /// The number of all documents, also nested ones, and how often each of these terms is there. Those that are not
    /// are left out.
    pub async fn frequencies(
        &self,
        terms: impl IntoIterator<Item = &Term>,
    ) -> Result<(i64, BTreeMap<Term, Frequency>)> {
        let mut builder = self.builder();
        let terms = terms.into_iter();
        let terms = terms.map(|(field, term)| (posting(*field, term), Value::unit()));
        let terms = terms.collect::<std::collections::BTreeSet<_>>();
        let terms = builder.param("((int, List(int)), ())", terms);
        let frequency = builder.read("frequency", FREQUENCY);
        let blocks = builder.read("blocks", BLOCKS);
        // As in Lucene, nested documents are documents too.
        let mut docs = vec![builder.docs()];
        docs.extend((1..=self.index.nested.len()).map(|scope| builder.nested(scope)));
        let docs = docs.iter().map(|docs| format!("({docs} | map(_ -> ()))"));
        let docs = docs.collect::<Vec<_>>().join(" + ");
        builder.output("documents", "((), int)", format!("{docs} | count"));
        builder.output(
            "frequency",
            "((int, List(int)), int)",
            format!("{terms} | join({frequency}, (term, (_, n)) -> (term, n))"),
        );
        builder.output(
            "occurrences",
            "((int, List(int)), int)",
            format!(
                "{terms} | join({blocks}, (term, (_, (_, ds, _))) -> \
                 (term, ds map ((_, _, n) -> n) fold_add)) \
                 | reduce((_, vals) -> (vals map ((v, n) -> (v, n) mul) fold_add, 1) enlist)"
            ),
        );
        let answer = self.ask(builder).await?;
        let read = |output: &str| {
            let rows = rows(&answer, output).iter().map(|(key, n, _)| {
                let [field, term] = key.fields()?;
                let field = usize::try_from(field.int()?)?;
                Ok(((field, term.text()?.to_string()), n.int()?))
            });
            rows.collect::<std::result::Result<BTreeMap<_, _>, anyhow::Error>>()
        };
        let occurrences = read("occurrences")?;
        let found = read("frequency")?.into_iter().map(|(term, documents)| {
            let occurrences = occurrences.get(&term).copied().unwrap_or(documents);
            let frequency = Frequency {
                documents,
                occurrences,
            };
            (term, frequency)
        });
        let found = found.collect();
        let documents = match rows(&answer, "documents").first() {
            Some((_, n, _)) => n.int()?,
            None => 0,
        };
        Ok((documents, found))
    }

    /// The number of all words in a field, and of different ones.
    pub async fn size(&self, field: usize) -> Result<Size> {
        let mut builder = self.builder();
        let frequency = builder.read("frequency", FREQUENCY);
        let stats = builder.read("stats", STATS);
        builder.output(
            "terms",
            "((), int)",
            format!("{frequency} | filter(((f, _), _) -> (f, {field}) eq) | map(_ -> ()) | count"),
        );
        builder.output(
            "words",
            "((), int)",
            format!("{stats} | filter((f, _) -> (f, {field}) eq) | map((_, (_, n)) -> ((), n))"),
        );
        let answer = self.ask(builder).await?;
        let one = |output: &str| match rows(&answer, output).first() {
            Some((_, n, _)) => n.int(),
            None => Ok(0),
        };
        Ok(Size {
            occurrences: one("words")?,
            terms: one("terms")?,
        })
    }
}
