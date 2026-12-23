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
options:
  - id: reply_style
    title: Replies
    default: while_working
    values:
      - {id: while_working, title: Answers while working, message_tool: say}
      - {id: end_of_turn, title: Answers at the end of the turn, message_tool: notify}
capabilities:
  - {capability: board/v1, need: mandatory}
  - {capability: code.read/v1, need: recommended}
  - {capability: shell.exec/v1, need: optional, delivery: direct}
  - {capability: web.search/v1, need: optional, delivery: search}
flows:
  - {package: phone-template, version: 2, need: optional}
skills:
  - {skill: fixture-skill, need: mandatory}
  - {skill: fixture-notes, need: optional, delivery: search}
---

Fixture persona.
