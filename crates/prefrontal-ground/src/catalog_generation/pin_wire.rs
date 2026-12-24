use super::{CatalogPin, PackageKind, Publisher};
use crate::catalog_github_skill::WireSource;
use serde::{de, ser::SerializeMap, Deserialize, Deserializer, Serialize, Serializer};

#[derive(Deserialize)]
struct WirePin {
    name: String,
    version: String,
    incarnation: Option<String>,
    kind: PackageKind,
    manifest_sha256: Option<String>,
    archive_sha256: Option<String>,
    publisher_fingerprint: Option<String>,
    publisher: Option<Publisher>,
    #[serde(default)]
    root: bool,
    #[serde(flatten)]
    source: WireSource,
}

impl<'de> Deserialize<'de> for CatalogPin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let pin = WirePin::deserialize(deserializer)?;
        let github = pin
            .source
            .entry(&pin.name, &pin.version)
            .map_err(de::Error::custom)?;
        let (manifest_sha256, archive_sha256, publisher_fingerprint) = if github.is_some() {
            if pin.kind != PackageKind::Skill
                || pin.manifest_sha256.is_some()
                || pin.archive_sha256.is_some()
                || pin.publisher_fingerprint.is_some()
                || pin.publisher.is_some()
            {
                return Err(de::Error::custom(
                    "a GitHub pin must be kind skill and carry no manifest, archive or publisher members",
                ));
            }
            Default::default()
        } else {
            (
                pin.manifest_sha256
                    .ok_or_else(|| de::Error::missing_field("manifest_sha256"))?,
                pin.archive_sha256
                    .ok_or_else(|| de::Error::missing_field("archive_sha256"))?,
                pin.publisher_fingerprint
                    .ok_or_else(|| de::Error::missing_field("publisher_fingerprint"))?,
            )
        };
        Ok(Self {
            name: pin.name,
            version: pin.version,
            incarnation: pin.incarnation,
            kind: pin.kind,
            manifest_sha256,
            archive_sha256,
            publisher_fingerprint,
            publisher: pin.publisher,
            root: pin.root,
            github,
        })
    }
}

impl Serialize for CatalogPin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(
            7 + usize::from(self.incarnation.is_some()) + usize::from(self.root),
        ))?;
        map.serialize_entry("name", &self.name)?;
        map.serialize_entry("version", &self.version)?;
        if let Some(incarnation) = &self.incarnation {
            map.serialize_entry("incarnation", incarnation)?;
        }
        map.serialize_entry("kind", &self.kind)?;
        if let Some(github) = &self.github {
            map.serialize_entry("source", "github")?;
            map.serialize_entry("repository", github.repository())?;
            map.serialize_entry("skill", github.skill())?;
            map.serialize_entry("content_sha256", github.content_sha256())?;
        } else {
            map.serialize_entry("manifest_sha256", &self.manifest_sha256)?;
            map.serialize_entry("archive_sha256", &self.archive_sha256)?;
            map.serialize_entry("publisher_fingerprint", &self.publisher_fingerprint)?;
            map.serialize_entry("publisher", &self.publisher)?;
        }
        if self.root {
            map.serialize_entry("root", &true)?;
        }
        map.end()
    }
}
