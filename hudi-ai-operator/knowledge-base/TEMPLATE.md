---
topic: <folder>/<name>
answers:
  - <a question a user or sub-skill would ask, in their words>
applies_to: <releases and table versions; say where behaviour differs>
sources:
  - <website page @ asf-site commit>
  - <code files @ master>
used_by: [<sub-skills that load this topic>]
last_verified: <date; list anything not yet checked as "to verify">
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# <Topic>

## Always true
3 to 6 hard facts that hold regardless of configuration. One line each.

## What it is for
Purpose, in a short paragraph. What it changes and what it does not.

## Where it applies
Table type, engine, table version.

## How it is turned on
One row per writer with the effective default. Check every default in the code.

## What working looks like
What shows up on the timeline or on storage.

## Looks wrong but is fine
States that are healthy and often mistaken for a problem.

## What goes wrong
Symptom | usual cause | topic or failure pattern to read next.

## Choosing
A few rules. Name the strategies that exist with one line each; do not explain how each one works.

## Related

Rules for authors:
- About 150 lines at most, so the file loads whole.
- A statement that differs by engine or version says so on the same line.
- Defaults come from the code, not from the website.
- Mark anything unchecked "to verify". Do not guess.
- The "# " title and the first three `answers` make the topic's entry in INDEX.md, so put the questions that best identify the topic first. After a change to either, run `python validate_knowledge_base.py --write-index`. For a new topic, first add "- `<folder>/<name>` : " to the right section of INDEX.md.
