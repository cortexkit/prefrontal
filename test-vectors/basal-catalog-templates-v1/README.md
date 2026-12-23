# Catalog template cutover vectors

Basal uses the catalog template's canonical mapped package id, such as
`cortexkit--flow-remind-at`. The previous registered package (`remind-at`) is
separate. Once the catalog template is installed, the previous package's
registering owner calls `package.supersede` to move future starts and withdraw
pending approval requests for the old package on this computer. An identical
retry returns the same result.

- `supersede.json`: successful request and reply from the registering owner,
  attested by the daemon as `reserved:prefrontal`.
- `supersede-not-installed.json`: `package.supersede` from the registering owner
  when the replacement template is not installed on this computer. The reply
  is `supersede_target_not_installed`.
- `supersede-unregistered.json`: `package.supersede` from the registering owner
  when the replacement template is installed but the old package was never
  registered on this computer. The reply is `package_unregistered`.
- `template-moved.json`: `flow.instantiate` on the previous package after
  supersede. `error.detail.use` names the replacement; existing instances
  are not ended by this operation.

The `catalog_templates_supersede_keeps_live_legacy_instances_and_withdraws_cards`
and `catalog_templates_supersede_reports_missing_target_before_missing_package`
tests capture the actual handler exchanges. Set
`BASAL_RECORD_CATALOG_TEMPLATE_VECTORS` to the output directory to regenerate,
then run `sha256sum README.md supersede-not-installed.json supersede-unregistered.json supersede.json template-moved.json > SHA256SUMS`
in that directory.
