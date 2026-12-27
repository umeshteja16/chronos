# Batched UDP reception

On Linux, create a `chronos_transport::UdpReceiver` from a bound `std::net::UdpSocket` and a batch size from 1 through `MAX_BATCH_SIZE` (128). An application can connect the socket to a sender or join a multicast group before handing it to the receiver.

Each datagram carries exactly one [canonical event frame](binary-format.md). Decoding preserves all event fields, including the sender-supplied receive timestamp and recording sequence. The receiver delivers datagrams in socket order, including duplicates and out-of-order source sequences, so callers can inspect actual feed behavior.

`receive` reads up to the configured limit using Linux `recvmmsg`. It returns immediately on an idle socket and retries interrupted calls. The syscall reads into preallocated payload slots using stack-resident I/O descriptors. The returned iterator borrows those slots and decodes each datagram as it is consumed. A malformed datagram or a datagram larger than the maximum frame size yields its own error, and the next datagram remains available. Dropping the iterator discards any unread results from that batch. [Linux batch receive](https://man7.org/linux/man-pages/man2/recvmmsg.2.html) and [datagram length reporting](https://man7.org/linux/man-pages/man2/recvmsg.2.html).

Under backpressure, callers can delay the next receive while processing a batch. The socket receive buffer is finite, and UDP senders may continue transmitting while a receiver is paused.

Use a [sequence tracker](feed-simulation.md) per logical source stream to classify the decoded events in receive order.
