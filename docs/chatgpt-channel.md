# The ChatGPT channel

Status: **enabled on 2026-12-03 with the owner's explicit approval** ("تمام نفذه", Telegram
message 52821100, 3 Dec 2026 10:44 EET, relayed by Main). Before that the channel existed but
was closed by default and had never been run.

## What is real

One dispatch through the orchestrator reached the owner's own ChatGPT session in the cloud
browser (config-a, signed in as him, Free plan) and came back verified:

    POST /tasks {"id":"cgpt-1","prompt":"What is 12 squared? Reply with the number only.",
                 "requires":["chatgpt"],"expected_answer":"144"}
    -> completed in 1 attempt
    -> {"answer": "144", "channel": "chatgpt",
        "verification": {"verifier": "expected_answer", "passed": true}}

The session itself was driven once, by hand: one prompt sent, one reply read ("144"), no
warning, no rate limit, no captcha. A second dispatch with a prompt that had no recorded
session answer was refused as permanent instead of being answered from the wrong record.

## How it runs, and why it is operator-serviced

The browser that holds the owner's session is reachable only from the tooling that drives
it; the service runs somewhere else with no transport between the two. So the browser step
is operator-serviced:

1. A task is submitted with `"requires": ["chatgpt"]`.
2. `examples/chatgpt_worker.py` starts `examples/chatgpt_bridge.py` (only with
   `--allow-browser-session`, and only with a bridge path).
3. The bridge looks in `ORCH_CHATGPT_SESSION` for a record whose `prompt` is exactly the
   dispatched prompt, and returns that record's `reply`. No record, a different prompt, or a
   record carrying a warning means refusal, not a guess.
4. The operator (or the agent acting as operator) writes the record after running the prompt
   in the session:

        {"prompt": "<exactly what was sent>", "reply": "<exactly what came back>",
         "at": "2026-12-03T10:44:55+02:00",
         "session": "chatgpt.com via cloud browser config-a", "warnings": []}

The exact-prompt rule is the whole safety story: the bridge cannot answer a question the
session was not asked.

## Rules while it is on

- One task at a time, a small number of tasks per day, no rapid repeats.
- Stop immediately on any warning, rate limit, captcha or sign of account risk, and report
  it. Nothing about that is worth retrying.
- Never automate writes through ChatGPT's own endpoints, and never run it unattended.

## Turning it off

Leave the `chatgpt` entry out of `extra_workers`, or drop `--allow-browser-session` from its
command. Both close the channel; the worker then fails a chatgpt task as permanent without
starting anything.
