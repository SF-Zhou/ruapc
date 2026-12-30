//! Parse application metadata once, before opening the connection.

use std::fmt;

use ruapc::Metadata;
use serde::de::{Deserializer, Error, MapAccess, Visitor};

use super::{Result, read_file};

#[derive(clap::Args)]
#[command(next_help_heading = "Request metadata")]
pub(super) struct Args {
    /// Add string metadata. Repeat for distinct lowercase keys. Use --metadata-file for secrets.
    #[arg(long = "metadata", value_name = "KEY=VALUE")]
    pub(super) entries: Vec<String>,
    /// Read a JSON object of string values from a file or - for stdin. Duplicate keys are rejected.
    #[arg(long = "metadata-file", value_name = "PATH")]
    pub(super) path: Option<String>,
}

impl Args {
    pub(super) fn load(&self) -> Result<Metadata> {
        let mut metadata = Metadata::new();
        for entry in &self.entries {
            let (key, value) = entry
                .split_once('=')
                .ok_or("expected --metadata KEY=VALUE")?;
            insert(&mut metadata, key, value)?;
        }
        if let Some(path) = &self.path {
            let text =
                read_file(path).map_err(|err| format!("cannot read --metadata-file: {err}"))?;
            // Serde's type errors can include the supplied value. Only pass on
            // diagnostics about keys and limits, never credential values.
            if !text.trim_start().starts_with('{') {
                return Err("expected --metadata-file to contain a JSON object of strings".into());
            }
            let mut de = serde_json::Deserializer::from_str(&text);
            de.deserialize_map(Fields(&mut metadata))
                .and_then(|()| de.end())
                .map_err(|err| format!("invalid --metadata-file: {err}"))?;
        }
        Ok(metadata)
    }
}

fn insert(metadata: &mut Metadata, key: &str, value: &str) -> Result<()> {
    if metadata.contains_key(key) {
        return Err("duplicate metadata key".into());
    }
    metadata.insert(key, value)?;
    Ok(())
}

// Visit entries directly so repeated JSON keys cannot overwrite earlier ones.
struct Fields<'a>(&'a mut Metadata);

impl<'de> Visitor<'de> for Fields<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object of strings")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some((key, value)) = map
            .next_entry::<String, String>()
            .map_err(|_| A::Error::custom("expected a JSON object of strings"))?
        {
            insert(self.0, &key, &value).map_err(A::Error::custom)?;
        }
        Ok(())
    }
}
