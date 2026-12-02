---
name: how-what-why
description: Decide where each piece of information goes when writing or reviewing code in this repo. How in the code, What in the tests, Why in the commit message, Why-not in code comments, and the larger design decisions in docs/design.md. Use whenever writing or changing Python code, tests, code comments or commit messages, and when reviewing a diff for comments that belong somewhere else.
---

# How / What / Why / Why not

Each kind of information has one home. Putting it anywhere else makes it go
stale, repeat itself, or get lost.

| Where | What it holds | Question it answers |
| --- | --- | --- |
| Code | How it works | "How does this do it?" |
| Tests | What it does | "What is it supposed to do?" |
| Commit message | Why it changed | "Why was this change made?" |
| Code comment | Why not | "Why isn't this done the obvious way?" |
| `docs/design.md`, `docs/threat-model.md` | Why the design is shaped so, and what is still open | "Why is it built this way?" |

## Code: How

The code itself is the only place that always matches what runs. Make it
readable through names and structure instead of explaining it in comments.

- If a comment is needed to follow *what a block does*, rename or extract
  instead.
- Do not narrate: `# loop over the root fields` above a loop adds nothing.

## Tests: What

A test is the executable statement of behavior. Someone who wants to know what
the gate promises should be able to read the test names and understand it.

- Name tests as the behavior: `test_a_post_with_text_plain_reads_the_query_from_the_url`,
  not `test_gate_2`.
- Assert the observable result, not the implementation path.
- Give an assertion a message when the failure would otherwise be cryptic.
- A new behavior and a bug fix both need a test that fails without the change.
- The tests come first, and the bypasses come first among the tests
  (`docs/stories.md`, "Rules for every story").

## Commit message: Why

The reason for a change does not live in the code, and it is the thing that is
hardest to recover later. Put it in the commit message (and the PR body, which
the squash commit reuses).

- Subject: what changed, in one line, imperative.
- Body, first: the problem or motivation, with the evidence if there is some
  (a measurement, an issue, a failure). Then a short summary of the approach.
  Do not walk through the diff; the diff already shows that.
- Written in English, even if the conversation is not.
- Reference issues in the body or PR (`Ref #12`), not in comments.

## Code comments: Why not

A comment is for what a reader cannot see in the code and would get wrong:
the road not taken. Write one when a reasonable person would try the obvious
approach, and it would be a mistake.

Examples of the kind to write (each rests on a decision in `docs/design.md`):

- Read the request with Starlette's `Request` and `QueryParams`, the classes
  the server uses, not with a parser of our own: two readers that differ are
  how an audit record gets a hole.
- `graphql-core` is pinned to the range Dagster needs, so that the gate and the
  server read a query alike.
- Do not log `variables` or a response body as they are: a run's config can
  hold secrets.
- No source believes a plain header: a mistake in the network isolation of the
  gate would put a forged name in the record.

A comment should:

- name the tempting alternative and say why it fails or what it costs;
- state a constraint or a trap that is invisible from the code;
- stay true as long as the code stays the same;
- point to the section of `docs/design.md` when the reason is long, instead of
  repeating it.

A comment should not:

- restate what the code does (that is the code's job, and tests cover What);
- explain why the change was made, or mention an issue number or "added for
  #12" (that is history, and belongs in the commit message);
- describe how it used to work.

## Before committing

Read your own diff with these checks:

1. For each new comment: is it a Why-not? If it explains the motivation for
   the change, move that to the commit message. If it restates the code,
   delete it or improve the names.
2. Is there behavior with no test that states it? Add one.
3. Does the commit message say why, before how?
4. Is there a "why not" the code is missing, a place where the next person
   will "simplify" it into a bug? Add a comment there.
5. Did the change settle something that `docs/design.md` or
   `docs/threat-model.md` marks **open** or **unverified**? Write the answer
   back there, with the Dagster version it was tried on.
