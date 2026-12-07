---
title: Guides for your repository
description: The files a repository holds to give its own guidance for each kind of change, which people, other agent tools and Legion's agents all read, and what Legion's agents do with them.
sidebar:
  order: 7
---

Your repository gives its own guidance for each kind of change in files that people and agent tools
already read. The same files serve a person, Claude Code, Codex, Oh My Pi and Legion's agents.
Legion adds no file name, no setting and no program for it. If your repository has no guides,
Legion works on it as before.

## What your repository holds

- **A guide for each kind of change** where a competent engineer could miss something. A kind can
  be a component, such as your Pulumi programs, or something that can occur in any file, such as a
  grant of access. Write the guide as an Agent Skill, a `.claude/skills/<name>/SKILL.md` file whose
  `description` says which changes it covers. Keep it short. Say what a good change does and why,
  what proves it works, and what a review must catch.
- **A pointer in the root agent file**, which every agent tool loads: `AGENTS.md`, or `CLAUDE.md` if
  there is no root `AGENTS.md`. The pointer says where the guides are listed, and does not list
  them.
- **A list for people** at the start of `CONTRIBUTING.md` if you have many guides or they live in more
  than one place. Give each guide's name and the changes it covers on one line.
- **Review checks for the whole repository**, in a file such as `review.md`, only for a check that
  applies to every kind of change. A rule that an author must design for goes in a guide, not only
  in the review checks.

Use an `AGENTS.md` or `CLAUDE.md` in a subdirectory for rules that apply to that directory.

## An example

In this repository, the root `AGENTS.md` points to the list at the start of `CONTRIBUTING.md`.
That list says the `pulumi` guide covers changes to the Pulumi programs.

```text
.
├── AGENTS.md
├── CONTRIBUTING.md
├── review.md
├── .claude/
│   └── skills/
│       └── pulumi/
│           └── SKILL.md
└── infra/
    └── AGENTS.md
```

The `pulumi` guide could read:

```markdown
---
name: pulumi
description: Use for changes to this repository's Pulumi programs.
---

## What a good change does

Keep existing resource names unless the change requires a rename. Pulumi uses those names to
track resources, so a rename can cause a replacement.

## What proves it works

From `infra/`, run `pulumi preview --stack test`. Include the preview output in the pull request
and say which resource changes you expect.

## What a review must catch

Request changes if the preview shows a replacement or deletion that the pull request does not
explain.
```

## What Legion's agents do with them

Each agent finds the guide list where the root agent file points, or at the start of
`CONTRIBUTING.md` if there is no pointer. It matches guides by what the change does, not just by
which paths it touches. A new access grant in a Pulumi program can match both the Pulumi guide and
an access guide. The agent matches again if another kind of work comes up. It reads each matched
guide in full, plus every `AGENTS.md` or `CLAUDE.md` in or above a directory the change touches.
It follows the instructions each file gives for its role.

- The planner lists the matched guides and agent files in each task of the plan. The architect does
  the same for any task it writes.
- The implementer follows the guides and runs their checks for a developer. It follows your
  repository's pull request format alongside Legion's own, and includes each command and its output
  in the pull request body.
- The tester runs a guide's test itself if the evidence is missing or does not cover the part of
  the system the change affects.
- The reviewer reads the root agent file, the guide list, the matched guides, the agent files for
  the changed directories and their parents, the review checks and your pull request template from
  the pull request's base branch. A change cannot set the rules it is reviewed by. The reviewer
  judges any new or edited rule as a proposal. It requests changes for a broken practice in a
  guide, missing evidence for a test a guide requires, a failed review check, or a section or line
  of your pull request template that the body leaves out. It cites the rule in each finding and
  lists the paths of the guides, agent files, review checks and template it applied on one line of
  the review.

A change to a guide governs pull requests after it merges into their base branch. Legion's reviewer
applies the same repository rules to each pull request it reviews. You don't need a separate CI
reviewer to apply those rules to Legion's work.

Read the [reference Legion's agents follow](https://github.com/cybermonklabs/legion/blob/main/skills/legion-worker/references/repository-guides.md).
