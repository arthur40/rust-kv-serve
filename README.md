# rust-kv-serve

A Rust server that simulates serving multiple LLM requests at once. It streams
placeholder tokens to each client and uses a scheduler to decide which requests
can run within a fixed KV-cache budget.

Requests wait in arrival order when there is not enough space. When a request
finishes, is cancelled, or disconnects, its reserved space is freed for another
request.

The backend is simulated: it generates `token_1`, `token_2`, and so on. It doesn't
currently run a real language model or allocate real KV-cache tensors.

## Run

With Rust and Cargo installed, run this from the project folder:

```sh
cargo run
```

In another terminal, send a request:

```sh
curl -N http://127.0.0.1:3000/generate \
  -H 'Content-Type: application/json' \
  -d '{"max_tokens":5}'
```

Tokens arrive one at a time, followed by a `finished` event. Run the command in
multiple terminals to try concurrent requests.

To change the limits:

```sh
cargo run -- --max-active 2 --cache-capacity 100
```

`max-active` limits the number of requests generating tokens at once.
`cache-capacity` sets the total budget in simulated token slots. Each active
request reserves its full `max_tokens` until it leaves the batch.

To see current requests and cache usage:

```sh
curl http://127.0.0.1:3000/stats
```

To cancel a running or waiting request, use its ID from the token events:

```sh
curl -i -X DELETE http://127.0.0.1:3000/requests/1
```

Replace `1` with the request's ID. 


Press Ctrl+C in the server terminal to stop accepting connections and let existing requests finish.

## Demo

Each example shows the commands and output from separate terminals. Start a fresh
server for each example so the request IDs match.

### Concurrent requests

![Two concurrent requests](demo-box1.png)

### Waiting for cache space

![A request waiting for cache space](demo-box2.png)

### Cancellation

![Cancelling a request and releasing its cache](demo-box3.png)