---
name: cortexkit.persona-swe-head
version: 42
display_name: Configuration Fixture
lifecycle: both
routing: {iq: 100, eq: 90}
tools: []
identity: {source: registry}
fragments: []
activation:
  target: agent
  contexts:
    - model_family: any
      harness: any
capabilities:
  - {capability: code.read/v1, need: recommended}
  - {capability: web.search/v1, need: optional, delivery: search}
flows:
  - {package: board-tidy, version: 9, need: mandatory}
  - package: docs-proposals
    version: 3
    instance: {params: {project_id: "$project_id"}}
  - {package: watch-file, version: 5, need: optional}
---

Fixture persona.
