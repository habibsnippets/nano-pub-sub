import time
import argparse
import sys
from dataclasses import dataclass

# In ZMQ, one import gave you everything.
# In DDS, the stack is layered — each layer has a job:
#   domain    → the DDS "universe" your nodes live in
#   topic     → the named, typed data channel
#   pub       → the writing side (DataWriter lives here)
#   sub       → the reading side (DataReader lives here)
#   idl       → type system — defines what a message IS
# ─────────────────────────────────────────────────────────────────────────────
from cyclonedds.domain import DomainParticipant
from cyclonedds.topic  import Topic
from cyclonedds.pub    import Publisher, DataWriter
from cyclonedds.sub    import Subscriber, DataReader
from cyclonedds.idl    import IdlStruct
from cyclonedds.idl.types import uint64, uint8, sequence
from cyclonedds.idl.annotations import key

# ── message type definition ───────────────────────────────────────────────────
# ZMQ equivalent:
#   pub.send_multipart([str(seq).encode(), str(send_time).encode(), payload])
#   — raw bytes, no schema, both sides must agree on format implicitly
#
# In DDS every topic has a TYPE. This struct IS the message contract.
# Both publisher and subscriber must use the same type — middleware enforces it.
# CDR (Common Data Representation) serializes this automatically on send
# and deserializes it automatically on receive. You never touch raw bytes.
#
# uint64       → 64-bit unsigned int (matches time.time_ns() range)
# sequence[byte] → variable-length byte array (our payload)
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class PingMsg(IdlStruct, typename="PingMsg"):
    seq:       uint64
    send_time: uint64
    payload:   sequence[uint8]

# ── argument parsing ──────────────────────────────────────────────────────────
# identical to ZMQ version — benchmark.py spawns us with these args
# ─────────────────────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser()
parser.add_argument("--n",       type=int,   default=1000,
                    help="number of messages to send")
parser.add_argument("--payload", type=int,   default=64,
                    help="payload size in bytes")
parser.add_argument("--rate-hz", type=float, default=100,
                    help="publish rate, 0 = flood")
args = parser.parse_args()


# ── DomainParticipant — the entry point into DDS ──────────────────────────────
# ZMQ equivalent: context = zmq.Context()
#
# But a ZMQ context is just a thread pool + socket factory.
# A DomainParticipant is much more:
#   - it joins DDS domain 0 (the default local domain)
#   - it immediately starts sending UDP multicast discovery beacons
#     (PDP — Participant Discovery Protocol) on 239.255.0.1:7400
#   - other participants on the same network hear these beacons
#     and build a map of who exists and what topics they have
#   - NO IP ADDRESS HARDCODED — discovery is automatic
#
# Domain 0 = the default domain. All nodes on domain 0 can see each other.
# You can isolate systems by using different domain numbers.
# ─────────────────────────────────────────────────────────────────────────────
participant = DomainParticipant()
# at this exact moment, DDS is already broadcasting:
# "hello, I am a participant on domain 0, I exist at <auto-detected IP>"


# ── Topic definitions ─────────────────────────────────────────────────────────
# ZMQ equivalent:
#   pub.bind("tcp://*:5555")      ← ping channel
#   sub.connect("tcp://localhost:5556")  ← pong channel
#
# In ZMQ the "channel" is a socket+port. You manage it.
# In DDS the "channel" is a Topic — a name + a type that lives in the
# global data space. Any participant who declares the same topic name
# with the same type can read from or write to it.
#
# "ping" → publisher writes here, subscriber reads here
# "pong" → subscriber writes here (echo), publisher reads here
#
# No ports. No addresses. The name IS the address.
# ─────────────────────────────────────────────────────────────────────────────
ping_topic = Topic(participant, "ping", PingMsg)
# DDS now knows: topic "ping" carries PingMsg structs
# any DataWriter for "ping" will be matched with any DataReader for "ping"

pong_topic = Topic(participant, "pong", PingMsg)
# same type, different name — the echo channel back to us

# ── DataWriter — the publishing side ─────────────────────────────────────────
# ZMQ equivalent:
#   pub = context.socket(zmq.PUB)
#   pub.bind("tcp://*:5555")
#
# Publisher is a container that holds QoS settings for all writers under it.
# DataWriter is the actual thing that writes data to the topic.
#
# Key difference from ZMQ:
#   ZMQ pub.bind() opens a port and waits for subscribers to connect TO IT.
#   DDS DataWriter doesn't bind anything. It writes into the topic.
#   DDS discovery matches it with any DataReader for the same topic
#   automatically, regardless of which machine they're on.
# ─────────────────────────────────────────────────────────────────────────────
writer = DataWriter(Publisher(participant), ping_topic)


# ── DataReader — the echo-receiving side ─────────────────────────────────────
# ZMQ equivalent:
#   sub = context.socket(zmq.SUB)
#   sub.connect("tcp://localhost:5556")
#   sub.setsockopt(zmq.SUBSCRIBE, b"")   ← had to opt-in to receive anything
#
# In ZMQ we had to:
#   1. know the address of the echo sender (localhost:5556)
#   2. explicitly subscribe to all topics with b""
#   3. manage the connection ourselves
#
# In DDS we just declare a reader for the pong topic.
# When dds_subscriber.py starts its DataWriter for "pong",
# DDS automatically matches them. No address. No opt-in filter.
# ─────────────────────────────────────────────────────────────────────────────
reader = DataReader(Subscriber(participant), pong_topic)


# ── discovery wait ────────────────────────────────────────────────────────────
# ZMQ equivalent: time.sleep(0.5)  ← our ugly slow joiner patch
#
# Both are sleeps. But the reason is different:
#
# ZMQ sleep: ZMQ has NO discovery. connect() is async and the first messages
#   sent before the TCP handshake completes are silently dropped forever.
#   The sleep is a hack — hope 500ms is enough for the OS to complete the
#   connection. If the subscriber is slow to start, messages are lost.
#
# DDS sleep: DDS HAS discovery, but it takes time. The participant is
#   broadcasting beacons every ~100ms. We wait 1.5s to give the subscriber
#   time to be discovered AND for the writer-reader matching to complete.
#   After this, DDS guarantees delivery. If we used TRANSIENT_LOCAL
#   durability QoS, we wouldn't even need this sleep — late joiners
#   would receive cached messages. That's the next step.
#
# Same symptom (a sleep), completely different cause.
# ─────────────────────────────────────────────────────────────────────────────
print("waiting for subscriber discovery...", file=sys.stderr)
time.sleep(1.5)
print("starting benchmark run", file=sys.stderr)


# ── payload construction ──────────────────────────────────────────────────────
# ZMQ equivalent: payload = b"x" * args.payload
#
# ZMQ took raw bytes directly.
# DDS sequence[byte] takes a Python list of ints (0-255).
# Same data, different container type.
# ─────────────────────────────────────────────────────────────────────────────
raw = list(range(256)) * (args.payload // 256 + 1)
payload = raw[:args.payload]   # list of ints, exact length requested

interval = (1.0 / args.rate_hz) if args.rate_hz > 0 else 0


# ── benchmark output header ───────────────────────────────────────────────────
# identical to ZMQ version — benchmark.py parses this CSV from stdout
# ─────────────────────────────────────────────────────────────────────────────
print("seq,rtt_ms", flush=True)


# ── main ping-pong loop ───────────────────────────────────────────────────────
# ZMQ equivalent:
#   send_time = time.time_ns()
#   pub.send_multipart([str(seq).encode(), str(send_time).encode(), payload])
#   sub.recv_multipart()          ← blocked here until echo arrived
#   recv_time = time.time_ns()
#
# ZMQ recv_multipart() BLOCKS the thread. Simple but inflexible.
# DDS take() is NON-BLOCKING — returns whatever arrived since last call.
# We poll in a tight loop with a 0.1ms sleep when empty.
#
# Why non-blocking in DDS?
# Because DDS is designed for systems where you have MANY readers and writers.
# Blocking on one reader would starve the others. The DDS way is to either:
#   a) poll with take() — what we do here
#   b) use a Listener (callback on arrival) — cleaner but more complex
#   c) use a WaitSet — block until ANY of N conditions is true
# For a simple benchmark, polling is fine.
# ─────────────────────────────────────────────────────────────────────────────
drops = 0

for seq in range(args.n):

    # ── write the ping ────────────────────────────────────────────────────────
    # ZMQ: pub.send_multipart([str(seq).encode(), str(send_time).encode(), payload])
    #   — manually encode each field, manually frame the multipart message
    #
    # DDS: writer.write(PingMsg(...))
    #   — construct a typed object, middleware serializes to CDR wire format
    #   — if no subscriber is matched yet, message is dropped (VOLATILE QoS)
    #   — with RELIABLE QoS it would be queued and retransmitted
    # ─────────────────────────────────────────────────────────────────────────
    send_time = time.time_ns()
    writer.write(PingMsg(
        seq       = seq,
        send_time = send_time,
        payload   = payload
    ))

    # ── wait for the pong echo ────────────────────────────────────────────────
    # ZMQ: frames = sub.recv_multipart()  ← single blocking call, done
    #
    # DDS: poll take() until we see our seq number come back.
    # We match on seq because DDS may deliver older cached samples
    # if the subscriber was slow — we want THIS specific echo, not a stale one.
    #
    # deadline = 500ms timeout, same as ZMQ version's sub.poll(timeout=500)
    # ─────────────────────────────────────────────────────────────────────────
    deadline = time.time() + 0.5    # 500ms to receive echo or count as drop
    echoed   = False

    while time.time() < deadline:
        samples = reader.take(10)   # take up to 10 samples from local cache
                                    # ZMQ had no equivalent — recv() got exactly one

        for sample in samples:
            if sample.seq == seq:   # match on sequence number
                                    # ZMQ didn't need this — recv() was ordered
                                    # DDS cache may have stale samples from
                                    # previous runs, so we verify seq explicitly
                recv_time = time.time_ns()
                rtt_ms = (recv_time - send_time) / 1_000_000
                print(f"{seq},{rtt_ms:.4f}", flush=True)
                echoed = True
                break

        if echoed:
            break

        time.sleep(0.0001)          # 0.1ms backoff — don't spin the CPU
                                    # ZMQ had no equivalent — recv() slept in kernel

    if not echoed:
        drops += 1
        # ZMQ: we used sub.poll(timeout=500) to detect this
        # DDS: same timeout logic, different mechanism


# ── final drop count ──────────────────────────────────────────────────────────
# identical to ZMQ version — benchmark.py reads this line
# ─────────────────────────────────────────────────────────────────────────────
print(f"#drops={drops}", flush=True)