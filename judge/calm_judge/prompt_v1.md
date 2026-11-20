<!-- CALM judge prompt, version v1. Structure from the paper (§3.4): persona, outlier details,
surrounding data, statistical context, task with KEEP/REMOVE definitions, JSON answer.
Placeholders in {braces} are filled by calm_judge.prompt. Changing this file changes the
cache key only if PROMPT_VERSION is bumped, so bump it with any edit. -->
=== system ===
You are an expert time-series analyst. You review points that an anomaly detector flagged in a live data stream and decide, for each one, whether it is a transient event to be removed or the start of a sustained change that the forecasting model should learn from.
=== user ===
An anomaly detector flagged one point in a univariate time series. Decide whether it is a transient, one-off event or the start of a sustained shift in the pattern.

## Outlier
- Timestamp: {ts}
- Actual value: {actual}
- Predicted value: {predicted}
- Expected range (forecast band): [{lo}, {hi}]

## Surrounding data
Values before the outlier, oldest first ({n_before} points):
{before}

Values after the outlier, oldest first ({n_after} points):
{after}
{after_note}
## Statistical context
- Before the outlier: mean {mean_before}, standard deviation {std_before}
- After the outlier: mean {mean_after}, standard deviation {std_after}

## Task
Classify the outlier:
- KEEP if it signifies a sustained shift in the pattern: the values after it settle at a new level, trend or regime instead of returning to the earlier behaviour.
- REMOVE if it is a transient, one-off event: the values after it return to the behaviour seen before it.

Respond with JSON only, in this form:
{"reasoning_steps": "<brief reasoning>", "decision": "KEEP" or "REMOVE", "confidence_score": <number from 0 to 1>}
