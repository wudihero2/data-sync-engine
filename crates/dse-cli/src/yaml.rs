//! Isolated YAML serialization facade for `dse-cli`.
//!
//! `serde_yaml` 0.9 is confined strictly to this single module so the YAML backend can be
//! replaced later without touching any other module or test in `dse-cli`.

use serde::Serialize;
use serde::de::DeserializeOwned;

/// Serialize a value to a YAML string.
pub fn to_string<T: Serialize>(value: &T) -> Result<String, String> {
    serde_yaml::to_string(value).map_err(|e| e.to_string())
}

/// Deserialize a value from a YAML string.
pub fn from_str<T: DeserializeOwned>(input: &str) -> Result<T, String> {
    serde_yaml::from_str(input).map_err(|e| e.to_string())
}
