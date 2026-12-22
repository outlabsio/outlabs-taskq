# outlabs-taskq 0.1.0a44 release notes

**Base release:** 0.1.0a43
**SQL contract:** 0.6.12 (unchanged)
**Protocol document:** 1.0.18 (unchanged)
**Packaged migrations:** 0001–0048 (unchanged)

Package-only fix for the HTTP facade (#63). Affected releases: 0.1.0a18
through 0.1.0a43, when workers claim over HTTP with a claim wait.

## HTTP facade: stop claiming for a client that has disconnected

A held claim (long poll) kept running on the API after its worker had stopped.
A job queued before the end of that wait (25 s by default) was leased to the
stopped worker and stayed `running` until the lease expired.

The facade asked `Request.is_disconnected()`, which reads the connection inside
an already cancelled scope. Under a `BaseHTTPMiddleware`, and the facade has one
of its own, the disconnect message is lost there, so the answer was always
"still connected". For the same reason the disconnect half of the
undeliverable-claim release added in 0.1.0a42 never took effect; its time limit
did.

- While a claim runs, the facade now waits for the disconnect message in a
  normal task. This also works when the host application adds its own
  `BaseHTTPMiddleware`.
- A held claim whose client has gone ends at its next poll round and claims
  nothing more. With the default `poll_interval` that is within about 1.5 s.
- A job claimed while the client disconnects is released at once with
  `release_job(cause='released')`. This does not consume retry budget.
- Claims that end this way appear as 503 in the access log. They appeared as
  200 before.

`uvicorn` joins the `dev` extra for tests over a real socket. Runtime
dependencies are unchanged.

## Rollout

No database step. API and worker processes can be upgraded independently and
in either order. The fix is in API code, so the API needs a44 to get it;
workers gain nothing from the upgrade.

Until the API runs a44: pause the queue, wait 30 s, then restart its workers
and resume the queue. If a job was already leased to a stopped worker, expire
it (`taskq job expire`).

## Known gaps

- If the response with a job is already on its way when the worker cancels its
  claim, the job is still leased to that worker until lease expiry. The API
  cannot see this case. The window was about 7 ms on a local connection and is
  wider on a slower network, or when the host does more work after the claim
  handler returns. Pausing the queue before a worker restart avoids it. The full
  fix is an idempotent claim token.
- A job that is already running when its worker process dies still waits for
  its lease to expire, as before. The same applies to a worker that is killed
  before its graceful drain has finished.
- Not tested behind a proxy. The API sees the disconnect only if the proxy
  closes its own connection to the API too.

## Validation

Recorded in the release pull request: the local development gate set from the
README.
