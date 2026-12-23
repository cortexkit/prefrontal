---
name: Mutation proof, stage-then-checkout
description: The exact loop for proving a test bites (green first, mutate, red, restore, green) with an applied-diff record and a restore proof.
keywords: mutation proof, mutation_evidence, stage-then-checkout, red proof, non-vacuous test, restore, git checkout, NON-VACUITY BREAK
---

# Mutation proof

A passing test proves nothing until you have seen it fail on a broken implementation.
Record each proof in the `mutation_evidence` field of your final report.

## The loop (one mutation at a time)

```
git add -A                                   # index = the state you restore to
T=<exact test name>                          # a filter that matches exactly this test
G=$(cargo test -q -p <crate> --lib $T -- --test-threads=1 2>&1 | grep -E '^test result')
echo "green: $G"                             # must read "1 passed; 0 failed"; if 0 passed, fix the filter first
<apply the mutant: break exactly the arm the test claims to defend, mark it // MUTANT>
git diff --stat                              # APPLIED evidence: non-empty, name the file
M=$(cargo test -q -p <crate> --lib $T -- --test-threads=1 2>&1 | grep -E '^test result')
echo "mutant: $M"                            # must read FAILED
git checkout -- <path> && touch <path>       # restore from the index; touch so a stale build cannot survive
git diff --stat                              # RESTORE evidence: empty
```

Then `case "$M" in *FAILED*) ;; *) echo "did not bite"; exit 1;; esac`.

## Rules

- Green first, on the same filter you will use for the mutant. A red-under-mutant is
  meaningless if the test was already red unmutated.
- Never `git checkout --`, `git restore` or `git stash` over UNSTAGED work: they restore
  from the index and take your work with the mutant. `git add -A` first, unconditionally.
- No copy-aside snapshots (`.orig`): a byte-identical compare against a stale snapshot
  cannot detect a restore from the wrong version.
- Do not end a mutation chain with `git commit`; commit in a separate command after
  `git diff --stat` is empty. A detached shell chain keeps running and can commit the mutant.
- Aim the mutant at the arm the test names, not at a neighbour. "Skip the whole function"
  proves less than "invert the one predicate".
- If a test imports compiled output, rebuild that output after both the mutation
  and the restore so the same test sees the intended version.

## What to record

Per entry: `control` (what you broke, one sentence), `expected_red` (the test name),
`captured_output` (the FAILED result line), `applied_evidence` (file, the `git diff --stat`
line during the mutant, and the empty stat after restore), `outcome: reddened`. A claim
without the two stat lines is a claim, not a proof, and `work(show)` flags it.
