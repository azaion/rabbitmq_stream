# rabbitmq_stream

A consumer for [RabbitMQ streams](https://www.rabbitmq.com/docs/streams) in pure Blood, and a decoder for the AMQP 1.0 message format they use. No FFI, no `unsafe`, no dependencies.

**Version 0.0.2, made with Blood 0.0.25.** Blood changes between versions, and so may this. Tested with RabbitMQ 4.3.0: on a stream of more than 100,000 messages, with chunks of over 250 MB, it gave the same result as the Python client `rstream`.

## What it does

- `login`, `subscribe` (from the first, the last or the next message, or an offset), `give_credit`, `heartbeat`, `unsubscribe`
- `ask_newest` and `newest_offset`: the offset of the newest message, to see how far behind you are
- `next_frame` and `key_of`: takes the received bytes apart; you own the socket, the buffer and the loop
- `Delivery`: the messages of a chunk with their offsets and the time they were written; plain, uncompressed batches and gzip batches; checks the checksum
- `Message`: text properties and body

## What it does not do yet

- **No TLS.** User and password go over the network as they are. Use it only inside a network you trust.
- No publishing, no creating or deleting of streams, no stored offsets, no super streams, no filters
- No snappy, lz4 or zstd batches: they end with a `ProtocolError`
- One subscription per connection, and it does not connect again by itself
- It connects to the address you give and does not ask for the stream's leader or replicas

## Install

```bash
blood pkg add github:azaion/rabbitmq_stream@v0.0.2 --caps Net
```

`--caps Net` allows the package to use the network, and nothing else.

## Use

```blood
let rx = std.bytes.Bytes.new()
rabbitmq_stream.login(fd, mut rx, "guest", "guest", "/")?
rabbitmq_stream.subscribe(fd, mut rx, "my-stream", .Offset(42))?
while true {
    while rabbitmq_stream.next_frame(rx.view_of(), 0)? is .Some(size) {
        let frame = rx.view_of()[4..4 + size]
        if rabbitmq_stream.key_of(frame)? == rabbitmq_stream.DELIVER {
            rabbitmq_stream.give_credit(fd)?
            let d = rabbitmq_stream.Delivery.open(frame)?
            while d.next(frame)? is .Some(place) {
                // The broker sends whole chunks, so the first messages can be older than asked for.
                if place.offset < 42 { continue }
                let message = rabbitmq_stream.Message.decode(d.bytes(frame, place))?
                // message.body, message.property("key")
            }
        }
        rx.consume(4 + size)
    }
    if std.sys.Net.recv_upto(fd, mut rx, 65536)? == 0 { break }
}
```

- Give credit once for each delivery, or the broker stops after ten.
- Send `heartbeat` at least every 30 seconds, also while nothing arrives: wait with `std.sys.Poll` and a time limit instead of a bare `recv_upto`.
- `CLOSE` and `METADATA_UPDATE` mean that the subscription is over.
- `rx` grows to the size of the largest chunk.
- To pause, call `unsubscribe` and go on sending heartbeats; to resume, `subscribe` at your next offset. `unsubscribe` drops the deliveries you have not handled yet, so nothing is lost and nothing comes twice.
- The answer to `ask_newest` comes between the deliveries, as a frame with the key `NEWEST`: give it to `newest_offset`. Brokers older than RabbitMQ 4.3 may tell only where their newest chunk begins.

[`example/`](example/main.blood) prints offset and size of every message in a stream:

```bash
RABBITMQ_ADDRESS=127.0.0.1 RABBITMQ_USER=guest RABBITMQ_PASS=guest STREAM=test blood run example.main
```

## Tests

```bash
blood check && blood test
```

They need no broker.

## License

[MIT](LICENSE)
