# Goal-Driven Coding

## Think before coding

- State assumptions and unresolved choices.
- Present meaningful alternatives with a recommendation.
- Ask one focused question when the answer changes the PR slice.

## Keep the slice simple

- Implement the minimum code that satisfies the issue's completion criteria (`끝나면 이렇게 돼요`).
- Introduce abstractions and configuration when the current slice has a concrete consumer.
- Match the existing repository style and boundaries.

## Keep the diff surgical

- Every changed line traces to the Plane issue, a review finding, or generated cleanup from those edits.
- Preserve existing user changes and report adjacent observations as follow-up candidates.
- Remove imports, variables, and functions made obsolete by the current edit.

## Loop on evidence

```text
step -> focused check -> evidence -> next step
```

- Bug fix: reproduce the failure, apply the smallest fix, pass the reproduction.
- Feature: connect each acceptance criterion to a scenario and focused check.
- Refactor: record equivalent behavior before and after the change.
