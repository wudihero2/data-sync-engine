//! Typed SQL fragments. Identifiers are always quoted; predicates are generated
//! from typed operations rather than accepted as arbitrary SQL strings.
use dse_core::{Error, Result};

pub fn identifier(name: &str) -> Result<String> {
    if name.is_empty() || name.chars().any(char::is_control) {
        return Err(Error::InvalidInput(
            "empty or control-containing identifier".into(),
        ));
    }
    Ok(format!("`{}`", name.replace('`', "``")))
}
pub fn qualified(database: &str, table: &str) -> Result<String> {
    Ok(format!("{}.{}", identifier(database)?, identifier(table)?))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    BigInt,
    LargeInt,
    Int,
    Date,
    DateTime,
    Varchar(u32),
    Decimal { precision: u8, scale: u8 },
}
impl ColumnType {
    pub fn sql(&self) -> Result<String> {
        Ok(match self {
            Self::BigInt => "BIGINT".into(),
            Self::LargeInt => "LARGEINT".into(),
            Self::Int => "INT".into(),
            Self::Date => "DATE".into(),
            Self::DateTime => "DATETIME(6)".into(),
            Self::Varchar(n) if *n > 0 && *n <= 65533 => {
                let n: u32 = *n;
                format!("VARCHAR({n})")
            }
            Self::Decimal { precision, scale }
                if *precision > 0 && *precision <= 38 && scale <= precision =>
            {
                format!("DECIMAL({precision},{scale})")
            }
            _ => return Err(Error::InvalidInput("invalid column type parameters".into())),
        })
    }
}

/// `'...'` string literal: backslashes and single quotes doubled.
pub fn string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub data_type: ColumnType,
    pub nullable: bool,
}
impl Column {
    pub fn definition(&self) -> Result<String> {
        if self.name.starts_with("__") {
            return Err(Error::InvalidInput(
                "source column uses reserved metadata prefix".into(),
            ));
        }
        Ok(format!(
            "{} {} {}",
            identifier(&self.name)?,
            self.data_type.sql()?,
            if self.nullable { "NULL" } else { "NOT NULL" }
        ))
    }
    /// VARIANT extraction uses a SQL string literal independent of identifier quoting.
    pub fn cast_payload(&self) -> Result<String> {
        identifier(&self.name)?;
        Ok(format!(
            "CAST(json_payload[{}] AS {})",
            string_literal(&self.name),
            self.data_type.sql()?
        ))
    }
}

#[derive(Debug, Clone)]
pub enum Purge {
    DropPartition(String),
    TruncatePartition(String),
    /// Numeric cutoff avoids injecting arbitrary predicates into DELETE.
    DeleteBefore {
        column: String,
        exclusive: i64,
    },
}
impl Purge {
    pub fn sql(&self, database: &str, table: &str) -> Result<String> {
        let target = qualified(database, table)?;
        Ok(match self {
            Self::DropPartition(p) => {
                format!("ALTER TABLE {target} DROP PARTITION {}", identifier(p)?)
            }
            Self::TruncatePartition(p) => {
                format!("TRUNCATE TABLE {target} PARTITION ({})", identifier(p)?)
            }
            Self::DeleteBefore { column, exclusive } => format!(
                "DELETE FROM {target} WHERE {} < {exclusive}",
                identifier(column)?
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quotes_odd_identifiers() {
        assert_eq!(qualified("db name", "a`b").unwrap(), "`db name`.`a``b`");
    }
    #[test]
    fn rejects_control_identifiers() {
        assert!(identifier("").is_err());
        assert!(identifier("a\nb").is_err());
    }
    #[test]
    fn validates_type_parameters() {
        assert!(ColumnType::Varchar(0).sql().is_err());
        assert!(ColumnType::Varchar(65534).sql().is_err());
        assert!(
            ColumnType::Decimal {
                precision: 2,
                scale: 3
            }
            .sql()
            .is_err()
        );
        assert_eq!(
            ColumnType::Decimal {
                precision: 18,
                scale: 4
            }
            .sql()
            .unwrap(),
            "DECIMAL(18,4)"
        );
    }
    #[test]
    fn nullable_definition() {
        let c = Column {
            name: "value".into(),
            data_type: ColumnType::BigInt,
            nullable: true,
        };
        assert_eq!(c.definition().unwrap(), "`value` BIGINT NULL");
    }
    #[test]
    fn rejects_reserved_source_columns() {
        assert!(
            Column {
                name: "__seq".into(),
                data_type: ColumnType::LargeInt,
                nullable: false
            }
            .definition()
            .is_err()
        );
    }
    #[test]
    fn casts_quoted_payload_keys() {
        let c = Column {
            name: "a'b".into(),
            data_type: ColumnType::BigInt,
            nullable: true,
        };
        assert_eq!(
            c.cast_payload().unwrap(),
            "CAST(json_payload['a''b'] AS BIGINT)"
        );
    }
    #[test]
    fn drop_partition_golden() {
        assert_eq!(
            Purge::DropPartition("p`1".into()).sql("db", "t").unwrap(),
            "ALTER TABLE `db`.`t` DROP PARTITION `p``1`"
        );
    }
    #[test]
    fn truncate_partition_golden() {
        assert_eq!(
            Purge::TruncatePartition("p1".into())
                .sql("db", "t")
                .unwrap(),
            "TRUNCATE TABLE `db`.`t` PARTITION (`p1`)"
        );
    }
    #[test]
    fn delete_golden() {
        assert_eq!(
            Purge::DeleteBefore {
                column: "__batch_id".into(),
                exclusive: 42
            }
            .sql("db", "t")
            .unwrap(),
            "DELETE FROM `db`.`t` WHERE `__batch_id` < 42"
        );
    }
}
