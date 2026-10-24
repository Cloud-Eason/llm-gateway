# Invalid: fault injection with 50% hangs at 150 requests/s (2026-10-24)

Every run dropped iterations (5,815–9,439), so the intended load was not applied (DESIGN.md §18.1). Unary requests
have no time-to-first-byte timeout (the TTFT timeout applies to streams only), so a hung unary request waits for the
target's total timeout (60 s for the mock) before the breaker or fallback serves it: about 75 hung requests per second
x 60 s needs some 4,500 VUs, against 1,600 allowed. Kept for the record; the report does not read this directory.
A valid run needs a decision on the scenario or the timeouts (DESIGN.md §12 item 18).
