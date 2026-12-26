//! The packages that one run over an install set has read and checked.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::package::{
    persona_content, role_content, verified_role_package, CheckedRole, Content, Package,
};
use crate::catalog_blob::{BlobCache, CatalogWire};
use crate::catalog_generation::{CatalogPin, CatalogRefusal, PackageKind};
use crate::catalog_skill::{load_skill, InstalledSkill};

/// Reads packages through the cache and keeps what it checked for the rest of
/// the run. An install set names the same role many times: once per persona that
/// delegates to it or builds on it, and again among the installed roles. The
/// generation that is active and the one that is ready often share packages,
/// too. Only packages that passed are kept, so a failed read is tried again.
pub(crate) struct PackageReads<'a> {
    pub(crate) cache: &'a BlobCache,
    pub(crate) wire: &'a dyn CatalogWire,
    roles: Checked<CheckedRole>,
    personas: Checked<Content>,
    skills: Checked<InstalledSkill>,
}

/// A name, a version and the two digests decide everything a check looks at.
type Release = [String; 4];
type Checked<T> = Mutex<BTreeMap<Release, Arc<T>>>;

fn release(pin: &CatalogPin) -> Release {
    [
        pin.name.clone(),
        pin.version.clone(),
        pin.manifest_sha256.clone(),
        pin.archive_sha256.clone(),
    ]
}

fn kept<T>(checked: &Checked<T>, pin: &CatalogPin) -> Option<Arc<T>> {
    checked.lock().unwrap().get(&release(pin)).cloned()
}

fn keep<T>(checked: &Checked<T>, pin: &CatalogPin, value: T) -> Arc<T> {
    let value = Arc::new(value);
    checked
        .lock()
        .unwrap()
        .insert(release(pin), Arc::clone(&value));
    value
}

impl<'a> PackageReads<'a> {
    pub(crate) fn new(cache: &'a BlobCache, wire: &'a dyn CatalogWire) -> Self {
        Self {
            cache,
            wire,
            roles: Mutex::default(),
            personas: Mutex::default(),
            skills: Mutex::default(),
        }
    }

    async fn fetch(&self, pin: &CatalogPin) -> Result<(Vec<u8>, Vec<u8>), CatalogRefusal> {
        let manifest = self.cache.fetch(self.wire, &pin.manifest_sha256).await?;
        let archive = self.cache.fetch(self.wire, &pin.archive_sha256).await?;
        Ok((manifest, archive))
    }

    pub(crate) async fn role(&self, pin: &CatalogPin) -> Result<Arc<CheckedRole>, CatalogRefusal> {
        if let Some(role) = kept(&self.roles, pin) {
            return Ok(role);
        }
        let (manifest, archive) = self.fetch(pin).await?;
        let role = verified_role_package(pin, &manifest, &archive)?;
        Ok(keep(&self.roles, pin, role))
    }

    pub(crate) async fn skill(
        &self,
        pin: &CatalogPin,
    ) -> Result<Arc<InstalledSkill>, CatalogRefusal> {
        if let Some(skill) = kept(&self.skills, pin) {
            return Ok(skill);
        }
        let skill = load_skill(pin, self.cache, self.wire).await?;
        Ok(keep(&self.skills, pin, skill))
    }

    /// A layer of a persona: a persona package, or the role package at its base.
    pub(super) async fn package<'p>(
        &self,
        pin: &'p CatalogPin,
    ) -> Result<Package<'p>, CatalogRefusal> {
        if pin.kind == PackageKind::Role {
            let role = self.role(pin).await?;
            return Ok(role_content(&role).into_package(pin));
        }
        let content = match kept(&self.personas, pin) {
            Some(content) => content,
            None => {
                let (manifest, archive) = self.fetch(pin).await?;
                let content = persona_content(pin, &manifest, &archive)?;
                keep(&self.personas, pin, content)
            }
        };
        Ok(Content::clone(&content).into_package(pin))
    }
}
