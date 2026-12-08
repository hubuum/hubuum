# Test authentication client compatibility

Use the [server OpenAPI document](../openapi.json) for request and response
types. For a deployed instance, its specification is available at
`/api-doc/openapi.json`. The [interaction guide](../authentication_interactions.md)
describes browser handoff, polling, completion and recovery after a lost response.

## Exercise a client with shared fixtures

The [fixture corpus](fixtures.json) and its [fixture schema](openapi.proposed.json)
contain deterministic examples for discovery, login, approval, candidate
verification and error handling. Treat any credentials in them as public test
data. Each case names the operation and the setup it requires, including path
parameters and authentication. Its request contains the JSON body or callback
query parameters.

Use the corpus's UTC clock, or shift every timestamp by the same offset to your
test clock. Preserve elapsed times and deliberately expired inputs. Negative
cases identify intentionally invalid request fields by JSON Pointer.

From the server repository root, check the fixtures with Python 3.11 or newer.

```sh
python3 -I -S tests/python/run.py unit tooling.test_auth_contract
```

To verify browser behavior, run the [hosted interaction checks](../authentication_interactions.md#reproducing-browser-qualification).
For an end-to-end sign-in through an SDK, CLI or frontend, use the
[client compatibility tests](ecosystem_qualification.md).

## Design history

The [original design and implementation review](https://github.com/hubuum/hubuum/blob/e5e5f1dabc61a79de2369d1b2f9225e1d97cdadb/docs/authentication/review.md)
records the decisions and evidence from development.
