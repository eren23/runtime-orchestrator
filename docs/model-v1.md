# Durable text model integration v1

The server accepts `Gateways[].OpenRouter` as its model transport.
It rejects OpenAI and other provider selectors with an explicit configuration error.
Catalog roles bind credential-free configuration and never construct an executing transport.
Actual provider calls need the credential and the budget of an operator.

The PostgreSQL ledger remains provider neutral.
It reserves exposure before dispatch and records stable operation IDs across retries.
Unknown external outcomes retain ownership and financial liability.
Removing a transport does not settle its historical operations or erase their evidence.
Test-only protocol drivers exercise retained count-liability and recovery boundaries without a provider SDK.

## The OpenRouter transport

`Gateways[].OpenRouter` selects the adapter of `internal/integration/openrouter`.
A model gateway selects `OpenRouter`.
The adapter uses the provider-neutral ledger interfaces and the standard library.
No live call ran through this adapter before 2026-11-13. Local tests use a synthetic HTTP transport and synthetic keys only.

OpenRouter is stateless. It has no token count call, no stored reply and no cancel by ID.
It reports the charged cost on each reply, and it has a cost lookup by generation ID.
The adapter thus reserves an upper limit, keeps the generation ID before it reads the reply, and settles the reported cost.

### Configuration

| Field | Rule |
|---|---|
| `Model` | `vendor/name`: two names with one `/`. A `:` variant is invalid. |
| `Revision` | The revision of the prices and of this configuration. |
| `Credential` | The API key. It is not part of the digest. A CatalogOnly role must have an empty credential. |
| `Provider` | The one upstream provider, as `name` or `name/variant`. |
| `Reasoning` | `none` or `low`. |
| `JSON` | Optional. The value `true` adds `response_format` with the type `json_object` to the request. |
| `Limits` | The calls, input tokens, output tokens and micro-USD of one run. |
| `Prices` | The maximum micro-USD for one million input tokens and output tokens, from 1 to 1,000,000,000. |
| `MaxOutputTokens` | From 1 to 2,048. |
| `UsefulSeconds` | From 1 to 60. |

- `ProgressVersion: 1` and `Reconcile: true` are necessary. The URL and the legacy credential of the gateway must be empty.
- The catalog digest includes each field except the credential.
- The catalog refuses a changed configuration for an existing gateway ID.
  A changed model, provider, price or setting thus needs a new gateway ID.
- The count allowance is 0. The ledger then makes no count effect, and a settled run can close for retention.
- `deploy/model-gateway-openrouter.example.json` shows a complete gateway entry.

### The fixed request

The agent supplies `{"input":"nonempty text"}`. The adapter sends this request and no other:

```json
{"model": "<Model>", "messages": [{"role": "user", "content": "<text>"}], "stream": true,
 "max_tokens": <MaxOutputTokens>, "reasoning": {"effort": "<Reasoning>"},
 "response_format": {"type": "json_object"},
 "provider": {"order": ["<Provider>"], "allow_fallbacks": false, "require_parameters": true,
              "data_collection": "deny", "max_price": {"prompt": <USD>, "completion": <USD>}}}
```

- `response_format` is present only when `JSON` is true.
- `max_price` has the configured prices in USD for one million tokens.
  OpenRouter refuses the request before generation when the provider costs more.
  The two prices are JSON numbers, as the provider routing guide shows. The OpenAPI file gives them the type `string`.
  The first paid call of a campaign must show that OpenRouter accepts the limit and applies it.
- The request sets no limit for a price for each request. A campaign must pin a provider that has no such price.
- The client sends to `https://openrouter.ai/api/v1` only. It has TLS 1.2 or newer, no environment proxy, no redirect and no retry.
- The client reads at most 4 MiB of one reply and at most 1 MiB of one event line.
- Tools, a system prompt, a temperature, a model fallback and a base URL setting do not exist.

### One call

1. The adapter checks the arguments. `BeginModel` takes one call slot of the run.
2. `DispatchModel` reserves tokens and money.
   The input reservation is the byte count of the text plus 256 tokens for the chat template.
   For a tokenizer that does not normalize the text, a token has one byte or more. This value is then an upper limit.
   The output reservation is `MaxOutputTokens`. The money reservation uses the configured prices and rounds up to one micro-USD.
3. If the ledger refuses the reservation, the operation ends as `preflight_denied` with no request.
4. The adapter sends one request. The request continues after the observation that started it.
   It stops at the deadline of the gateway request.
5. The adapter writes the generation ID from the header `X-Generation-Id` to the ledger before it reads the body.
6. At the end of the stream, the adapter settles the tokens and the cost of the last usage event.
   The cost rounds up to one micro-USD. The usage event must have the two token counts.
7. If the ID write or the terminal write fails, the adapter tries it again each 200 ms while the stream has time.
   It stops when the ledger refuses the write. OpenRouter keeps no reply text.
8. Each observation returns the ledger state. `LookupProgress` and `Lookup` read the ledger only.

Nothing authorizes a second request for one operation. A timeout, a lost lease, a 429 reply or a 5xx reply does not.

### Outcomes

| End of the call | Ledger | The agent gets |
|---|---|---|
| Finish reason `stop`, text not empty | Terminal `completed`. Cost settled. | The text |
| Finish reason `length` | Terminal `incomplete`. Cost settled. | `incomplete`, no text |
| Other finish reason, or `stop` with empty text | Terminal `failed`. Cost settled. | `failed` |
| Error event, malformed event, no end marker, or usage with a missing cost or token count | Not terminal from the stream. The lookup settles the cost. | Nothing |
| An event with the ID of another generation | Not terminal from the stream. The lookup settles the cost. | Nothing |
| A reply that a provider key of the account paid (`is_byok`) | Not terminal. The reservation stays held. | Nothing |
| Status other than 200 with a generation ID | Not terminal from the stream. The lookup settles the cost. | Nothing |
| No generation ID: a transport error, or a reply with no ID header | Unknown. The reservation stays held until an operator settles it at the full reservation. | Nothing |
| Tokens or cost above the reservation | The ledger refuses the record. The reservation stays held. | Nothing |

`ReconcileAccounting` in the maintenance role does the lookup. It sends no request before the deadline.
After the deadline, it sends `GET /generation?id=` for the recorded ID, at most 16 times with 10 seconds between the attempts.

A final record for that ID ends the operation as `reply_lost` with its cost. The text is lost, and no agent gets a result.
A record is final when it has a finish reason or when `cancelled` is true.
The record must also have a cost and the two native token counts.

A 404 reply or a reply that is not readable changes nothing.
A record that is not final or has a missing value also changes nothing.
The reservation then stays held, and a later attempt reads the record again. A record for another ID is a conflict.

### Known limits

- No agent gets a lost reply. The lookup recovers only its cost.
- No exact token count exists before a call. For English text, the byte bound is about three to four times the real input.
  A call holds that amount against the run limits while it runs. A call can thus end as `preflight_denied` although its real tokens fit.
- The 256 tokens for the chat template are an assumption.
  If a provider adds more hidden input than that, the record is above the reservation and the reservation stays held.
- No cancel by ID exists. The adapter closes the connection at the deadline. Some upstream providers then bill the full reply.
- The generation ID comes from the response header only. The OpenRouter documents say that each endpoint returns it.
  No live call confirmed this before 2026-11-13.
- The cost is the value that OpenRouter reports. The adapter does not calculate it from tokens.
  The reservation is an upper limit of the cost only under the four assumptions of the next item.
- The reservation is an upper limit of the cost only under these assumptions:
  (a) the tokenizer does not normalize text, (b) the hidden input is 256 tokens or less,
  (c) the reasoning tokens stay inside `max_tokens`, and (d) the model has no price that is not per token, for example a price for each request.
  `max_price` caps only the prompt and completion prices, so it does not cap (d).
  With a generation ID, the ledger refuses a cost above the reservation, and the reservation stays held.
- The adapter does not check the model name or the provider name of a reply.
  A campaign must check them through the generation lookup.
- Reasoning tokens count as output tokens.
- The stream belongs to the process that sent the request. If that process stops, the reply is lost.
  The kernel does not send the request again. The agent becomes blocked, and an agent with its own code has no retry (`docs/protocol.md`).
- A reservation with no generation ID stays held. A 429 reply before generation has this result.
  The lookups cannot end that operation, and its run cannot close for retention.
  After the deadline and the 16 lookups, an operator can end it with the recovery command `model_settle_maximum`.
  The command records the full reservation of the operation as its cost: the input, output and money reservations.
  It does not record zero, because no live evidence shows that OpenRouter bills nothing for a refused request.
  The amount is the adapter bound under the assumptions (a) to (d). A real cost above it is not recorded.
  The comparison of the credit use of the key with the sum of the ledger is the only check for such a cost.
  The terminal disposition is `model_reserved_maximum`. The run can then close. See `docs/recovery-control.md`.
- OpenRouter states no rule for the time at which a generation record is final.
  The adapter uses the finish reason and the `cancelled` flag.
  A campaign must compare the credit use of its key with the sum of the ledger.
- The byte bound assumes a tokenizer that does not normalize text.
  Unicode normalization can make more tokens than the text has bytes. The record is then above the reservation.
- The OpenRouter account must have no provider keys. The adapter refuses a reply that such a key paid.

Sources checked 2026-11-13: five pages of the OpenRouter documents and <https://openrouter.ai/openapi.json>.
The pages are "Streaming", "Errors and debugging", "Get a generation", "Usage accounting" and "Provider selection".
Their index is <https://openrouter.ai/docs/llms.txt>.

## Retention and compatibility

No columns were added to existing manifest-covered rows. Optional gateway
catalog fields omit their zero values, preserving legacy configuration bytes.
Evidence tables are appended at indices 17 and 18; all historical indices,
manifests and cursors retain their meaning. Model requests/results/usage follow
existing evidence retention and expiry. Nonterminal model operations and pending
accounting claims block closure, as do unresolved core effects. Expiry deletes
model operations and counters; their scheduling rows cascade without changing
old row shapes. Closed legacy manifests and cursor-17 expiry are regression tested.
