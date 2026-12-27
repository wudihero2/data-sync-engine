//! `rename_meta_columns`: change the physical names of a table's metadata columns
//! (docs/schema.md 1.1 point 5).
//!
//! For every metadata column whose name changes, `ALTER TABLE ... RENAME COLUMN` runs on each
//! table of the column's layer: `log`, `raw`, and the shadow (`raw.{table}__shadow`) when it
//! exists. `raw_v` is then dropped and recreated with the new `is_deleted` name, and every
//! metadata column's `dse:meta=<key>` comment is checked and restored if missing. Doris keeps
//! the comment across a rename and updates `function_column.sequence_col` when the `seq`
//! column is renamed.
//!
//! The same operation adds the optional log columns ([`OPTIONAL_LOG_COLUMNS`], today
//! `cdc_rowid`) that a log created before they existed lacks: a nullable `ADD COLUMN` at the
//! end of the log, which Doris runs as a light schema change (checked first; a table without
//! `light_schema_change` is refused, not rewritten). It runs on every call and does nothing
//! when the columns exist, so a rename request with no renames (`target: add_missing`) is the
//! explicit "add the missing columns" operation. `raw` and `raw_v` are untouched by it.
//!
//! The operation is safe to rerun after a partial failure: before each rename it reads the
//! current physical columns of the table and skips columns that already carry the new name.
//! A table that has neither (or both) names is an error that needs an operator.
//!
//! The caller must hold the table's exclusive `WriteGate` (no loads or applies may run against
//! the old names), and must afterwards replace the table binding with the returned
//! [`TableDdl`], whose schema carries the new names.
//!
//! Renamability, verified live on Doris 4.1.5 (`tests/rename_it.rs`): every metadata column
//! can be renamed except `cdc_date`, the log partition column (`AUTO PARTITION BY RANGE
//! (date_trunc(cdc_date, 'day'))`), which Doris refuses to rename. See [`renamable`].
use crate::{
    Doris,
    ddl::{ExpectedColumn, OPTIONAL_LOG_COLUMNS, TableDdl, columns},
    sql::{identifier, qualified},
};
use dse_core::{
    Error, Result,
    meta_columns::{Layer, MetaColumn, MetaColumnNames},
};
use dse_engine::{RawTarget, TableSchema};
use mysql_async::prelude::Queryable;
use std::sync::Arc;

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// Whether Doris 4.1.5 can rename this metadata column on an existing table.
pub fn renamable(col: MetaColumn) -> bool {
    !matches!(col, MetaColumn::CdcDate)
}

/// One rename applied (or found already applied) on one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenameStep {
    /// `db.table`.
    pub table: String,
    pub column: MetaColumn,
    pub from: String,
    pub to: String,
    /// `false` when the table already had the new name (rerun after a partial failure).
    pub applied: bool,
}

#[derive(Debug, Clone)]
pub struct RenameReport {
    pub steps: Vec<RenameStep>,
    /// Comments restored to `dse:meta=<key>`, as `db.table.column`.
    pub comments_fixed: Vec<String>,
    /// Optional log columns added by this call, as `db.table.column`.
    pub added: Vec<String>,
    /// The table's DDL with the new names; rebind the table with it.
    pub ddl: TableDdl,
}

pub fn rename_sql(table: &str, from: &str, to: &str) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {table} RENAME COLUMN {} {}",
        identifier(from)?,
        identifier(to)?
    ))
}

pub fn comment_sql(table: &str, column: &str, comment: &str) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {table} MODIFY COLUMN {} COMMENT {}",
        identifier(column)?,
        crate::sql::string_literal(comment)
    ))
}

/// `ALTER TABLE <log> ADD COLUMN <definition>`: one fixed shape per column definition.
pub fn add_column_sql(table: &str, column: &ExpectedColumn) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {table} ADD COLUMN {}",
        column.definition()?
    ))
}

/// Whether a `SHOW CREATE TABLE` text says the table uses light schema change.
pub fn is_light_schema_change(show_create: &str) -> bool {
    show_create.contains("\"light_schema_change\" = \"true\"")
}

/// How many times (100 ms apart) to look for a new column; a light change shows at once.
const ADD_COLUMN_POLLS: usize = 100;

/// The renames a change needs, after validating the new names.
pub fn plan(
    schema: &TableSchema,
    next: &MetaColumnNames,
) -> Result<Vec<(MetaColumn, String, String)>> {
    let source: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    next.validate(&source)?;
    let changes = schema.meta.diff(next);
    if let Some((c, _, _)) = changes.iter().find(|(c, _, _)| !renamable(*c)) {
        return Err(Error::InvalidInput(format!(
            "metadata column {} cannot be renamed after creation",
            c.key()
        )));
    }
    Ok(changes)
}

/// Rename the metadata columns of `ddl`'s table to `next` (see the module docs).
pub async fn rename_meta_columns(
    doris: &Doris,
    ddl: &TableDdl,
    next: &MetaColumnNames,
) -> Result<RenameReport> {
    let b = &ddl.binding;
    let changes = plan(&b.schema, next)?;
    let mut schema = TableSchema::clone(&b.schema);
    schema.meta = next.clone();
    schema.validate()?;
    let mut new_ddl = ddl.clone();
    new_ddl.binding.schema = Arc::new(schema);

    let mut tables = vec![
        (Layer::Log, b.log_db.clone(), b.log_table.clone()),
        (Layer::Raw, b.raw_db.clone(), b.raw_table.clone()),
    ];
    if !columns(doris, &b.raw_db, &b.shadow_table())
        .await?
        .is_empty()
    {
        tables.push((Layer::Raw, b.raw_db.clone(), b.shadow_table()));
    }
    let mut steps = Vec::new();
    let mut comments_fixed = Vec::new();
    let mut added = Vec::new();
    for (layer, db, table) in &tables {
        let qualified_name = qualified(db, table)?;
        let current = columns(doris, db, table).await?;
        if current.is_empty() {
            return Err(Error::NotFound);
        }
        let has = |n: &str| current.iter().any(|c| c.name.eq_ignore_ascii_case(n));
        for (col, from, to) in changes
            .iter()
            .filter(|(c, _, _)| c.layers().contains(layer))
        {
            let applied = match (has(from), has(to)) {
                (true, false) => {
                    doris
                        .sql
                        .get_conn()
                        .await
                        .map_err(err)?
                        .query_drop(rename_sql(&qualified_name, from, to)?)
                        .await
                        .map_err(err)?;
                    true
                }
                (false, true) => false,
                (old, new) => {
                    return Err(Error::InvalidInput(format!(
                        "{db}.{table}: cannot rename {} from {from} to {to} \
                         (old name present: {old}, new name present: {new})",
                        col.key()
                    )));
                }
            };
            steps.push(RenameStep {
                table: format!("{db}.{table}"),
                column: *col,
                from: from.clone(),
                to: to.clone(),
                applied,
            });
        }
        if *layer == Layer::Log {
            for col in OPTIONAL_LOG_COLUMNS {
                let name = next.name(col);
                let now = columns(doris, db, table).await?;
                if now.iter().any(|c| c.name.eq_ignore_ascii_case(name)) {
                    continue;
                }
                let visible = add_and_wait_for_column(
                    async {
                        let mut conn = doris.sql.get_conn().await.map_err(err)?;
                        let create: Option<(String, String)> = conn
                            .query_first(format!("SHOW CREATE TABLE {qualified_name}"))
                            .await
                            .map_err(err)?;
                        if !create.is_some_and(|c| is_light_schema_change(&c.1)) {
                            return Err(Error::InvalidInput(format!(
                                "{db}.{table}: not a light schema change table; adding {name} \
                         would rewrite the data, so it was not attempted"
                            )));
                        }
                        let def = new_ddl.log_column(col).ok_or_else(|| {
                            Error::InvalidInput(format!("{} is not a log column", col.key()))
                        })?;
                        conn.query_drop(add_column_sql(&qualified_name, &def)?)
                            .await
                            .map_err(err)?;
                        Ok(())
                    },
                    || async {
                        Ok(columns(doris, db, table)
                            .await?
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(name)))
                    },
                )
                .await?;
                if !visible {
                    return Err(err(format!("{db}.{table}: column {name} did not appear")));
                }
                added.push(format!("{db}.{table}.{name}"));
            }
        }
        // Every metadata column of this layer keeps its dse:meta tag.
        let after = columns(doris, db, table).await?;
        for col in MetaColumn::ALL
            .into_iter()
            .filter(|c| c.layers().contains(layer))
        {
            let name = next.name(col);
            let tag = col.comment_tag();
            if let Some(c) = after.iter().find(|c| c.name.eq_ignore_ascii_case(name))
                && !c.comment.starts_with(&tag)
            {
                doris
                    .sql
                    .get_conn()
                    .await
                    .map_err(err)?
                    .query_drop(comment_sql(&qualified_name, name, &tag)?)
                    .await
                    .map_err(err)?;
                comments_fixed.push(format!("{db}.{table}.{name}"));
            }
        }
    }
    let mut conn = doris.sql.get_conn().await.map_err(err)?;
    // raw_v filters on the is_deleted column by name: rebuild it from the new layout (only
    // when a name changed; adding a log column does not touch it).
    if !changes.is_empty() {
        conn.query_drop(format!(
            "DROP VIEW IF EXISTS {}",
            qualified(&new_ddl.raw_v_db, &b.raw_table)?
        ))
        .await
        .map_err(err)?;
        conn.query_drop(new_ddl.raw_v_sql()?).await.map_err(err)?;
    }
    // Sanity: the live table's sequence column follows the rename.
    let create: Option<(String, String)> = conn
        .query_first(format!(
            "SHOW CREATE TABLE {}",
            new_ddl.binding.raw(RawTarget::Live)?
        ))
        .await
        .map_err(err)?;
    let want = format!(
        "\"function_column.sequence_col\" = \"{}\"",
        next.name(MetaColumn::Seq)
    );
    if !create.is_some_and(|c| c.1.contains(&want)) {
        return Err(err(format!(
            "{}.{}: sequence column is not {} after rename",
            b.raw_db,
            b.raw_table,
            next.name(MetaColumn::Seq)
        )));
    }
    Ok(RenameReport {
        steps,
        comments_fixed,
        added,
        ddl: new_ddl,
    })
}

async fn add_and_wait_for_column<Add, Vis, VisFut>(add: Add, mut visible: Vis) -> Result<bool>
where
    Add: std::future::Future<Output = Result<()>>,
    Vis: FnMut() -> VisFut,
    VisFut: std::future::Future<Output = Result<bool>>,
{
    add.await?;
    for _ in 0..ADD_COLUMN_POLLS {
        if visible().await? {
            return Ok(true);
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_engine::testkit::{lot_schema, renamed_meta};

    #[tokio::test]
    async fn add_column_visibility_can_check_out_the_only_connection() {
        let pool = tokio::sync::Semaphore::new(1);
        assert!(
            add_and_wait_for_column(
                async {
                    let _ddl_conn = pool.try_acquire().expect("DDL checkout");
                    Ok(())
                },
                || async {
                    let _metadata_conn = pool.try_acquire().expect("metadata checkout");
                    Ok(true)
                },
            )
            .await
            .unwrap()
        );
    }

    #[test]
    fn rename_golden() {
        assert_eq!(
            rename_sql("`raw`.`t`", "__seq", "chg_seq").unwrap(),
            "ALTER TABLE `raw`.`t` RENAME COLUMN `__seq` `chg_seq`"
        );
        assert_eq!(
            comment_sql("`raw`.`t`", "chg_seq", "dse:meta=seq").unwrap(),
            "ALTER TABLE `raw`.`t` MODIFY COLUMN `chg_seq` COMMENT 'dse:meta=seq'"
        );
    }

    #[test]
    fn add_column_is_one_fixed_nullable_statement() {
        let ddl = TableDdl::new(
            crate::apply::TableBinding::new(lot_schema("lot"), "log", "raw"),
            "raw_v",
        );
        let def = ddl.log_column(MetaColumn::CdcRowid).unwrap();
        assert_eq!(
            add_column_sql("`log`.`lot`", &def).unwrap(),
            "ALTER TABLE `log`.`lot` ADD COLUMN `__cdc_rowid` VARCHAR(32) NULL \
             COMMENT 'dse:meta=cdc_rowid'"
        );
        // The added column is the last one of the log layout, so ADD COLUMN (at the end)
        // yields exactly the layout `ensure` expects; and it is only ever nullable.
        assert_eq!(ddl.log_columns().last().unwrap(), &def);
        assert!(def.nullable);
        // Only optional columns can be added, and a renamed column keeps its tag.
        assert_eq!(OPTIONAL_LOG_COLUMNS, [MetaColumn::CdcRowid]);
        assert!(ddl.log_column(MetaColumn::Seq).is_some());
        let r = TableDdl::new(
            crate::apply::TableBinding::new(
                dse_engine::testkit::lot_schema_with_meta("lot", renamed_meta()),
                "log",
                "raw",
            ),
            "raw_v",
        );
        assert!(
            add_column_sql("`log`.`lot`", &r.log_column(MetaColumn::CdcRowid).unwrap())
                .unwrap()
                .contains("ADD COLUMN `chg_rowid` VARCHAR(32) NULL")
        );
    }

    #[test]
    fn light_schema_change_and_missing_column_message() {
        assert!(is_light_schema_change(
            "PROPERTIES (\n\"light_schema_change\" = \"true\"\n)"
        ));
        assert!(!is_light_schema_change(
            "PROPERTIES (\"light_schema_change\" = \"false\")"
        ));
        assert!(!is_light_schema_change(
            "PROPERTIES (\"replication_num\" = \"1\")"
        ));
        let ddl = TableDdl::new(
            crate::apply::TableBinding::new(lot_schema("lot"), "log", "raw"),
            "raw_v",
        );
        let msg =
            crate::ddl::missing_optional_log_columns(&ddl, &["__seq", "json_payload"]).unwrap();
        assert!(
            msg.contains("__cdc_rowid") && msg.contains("dse meta add-missing lot"),
            "{msg}"
        );
        // Present (any case) = nothing to do: the operation is idempotent.
        assert!(crate::ddl::missing_optional_log_columns(&ddl, &["__CDC_ROWID"]).is_none());
    }

    #[test]
    fn plan_validates_and_refuses_cdc_date() {
        let s = lot_schema("lot");
        let changes = plan(&s, &renamed_meta()).unwrap();
        assert!(
            changes
                .iter()
                .any(|(c, _, to)| *c == MetaColumn::Seq && to == "chg_seq")
        );
        let date = MetaColumnNames::with_overrides([(MetaColumn::CdcDate, "chg_date")]).unwrap();
        assert!(plan(&s, &date).is_err());
        let clash = MetaColumnNames::with_overrides([(MetaColumn::Seq, "LOT_ID")]).unwrap();
        assert!(plan(&s, &clash).is_err(), "collides with a source column");
        assert!(plan(&s, &MetaColumnNames::defaults()).unwrap().is_empty());
        assert!(MetaColumn::ALL.iter().filter(|c| !renamable(**c)).count() == 1);
    }
}
