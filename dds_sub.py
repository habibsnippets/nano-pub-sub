import time
from dataclasses import dataclass

# ── DDS imports ───────────────────────────────────────────────────────────────
# ZMQ equivalent: import zmq
#
# Same layered imports as the publisher.
# Both sides import the full stack because both sides are
# simultaneously a reader AND a writer — ping comes in, pong goes out.
# In ZMQ this meant two explicit sockets.
# In DDS this means two topics in the shared data space.
# ─────────────────────────────────────────────────────────────────────────────
from cyclonedds.domain import DomainParticipant
from cyclonedds.topic  import Topic
from cyclonedds.pub    import Publisher, DataWriter
from cyclonedds.sub    import Subscriber, DataReader
from cyclonedds.idl    import IdlStruct
from cyclonedds.idl.types import uint64, uint8, sequence
from cyclonedds.idl.annotations import key

# ── message type — identical to publisher ─────────────────────────────────────
# ZMQ equivalent: nothing. ZMQ had no type system.
#
# This struct must be byte-for-byte identical on both sides.
# DDS enforces this at connection time using type hashing.
# If publisher has seq as uint32 and subscriber has it as uint64,
# DDS refuses to match them — you get a type mismatch error at startup,
# not a silent corruption mid-run.
#
# In ZMQ if you changed the message format on one side, the other side
# would receive garbage bytes and either crash or silently misparse.
# There was no contract. DDS makes the contract explicit and enforced.
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class PingMsg(IdlStruct, typename="PingMsg"):
    seq:       uint64
    send_time: uint64
    payload:   sequence[uint8]


# ── DomainParticipant ─────────────────────────────────────────────────────────
# ZMQ equivalent: context = zmq.Context()
#
# Identical call on both sides — both join domain 0.
# The moment this line runs, this process starts broadcasting UDP multicast
# beacons announcing its existence on the network.
# The publisher's participant hears these beacons and begins
# the SEDP handshake (Simple Endpoint Discovery Protocol) to match
# writers with readers by topic name and type.
#
# In ZMQ: context had no network presence. It was just a thread pool.
# In DDS: participant IS a network entity from the moment it's created.
# ─────────────────────────────────────────────────────────────────────────────
participant = DomainParticipant()

# ── Topic definitions ─────────────────────────────────────────────────────────
# ZMQ equivalent:
#   socket.connect("tcp://localhost:5555")   ← receive pings here
#   pub.bind("tcp://*:5556")                 ← send pongs here
#
# In ZMQ the subscriber needed to KNOW the publisher's address.
# tcp://localhost:5555 is hardcoded knowledge — tightly coupled.
# If the publisher moves to a different machine you change this line.
#
# In DDS neither side knows the other's address.
# The subscriber declares "I want to read from topic ping"
# The publisher declared "I write to topic ping"
# DDS matches them. The address is an implementation detail
# that lives inside the middleware, not in your code.
#
# ping_topic → we READ from this (publisher writes pings here)
# pong_topic → we WRITE to this (publisher reads pongs here)
# ─────────────────────────────────────────────────────────────────────────────
ping_topic = Topic(participant, "ping", PingMsg)
pong_topic = Topic(participant, "pong", PingMsg)


# ── DataReader — receive incoming pings ───────────────────────────────────────
# ZMQ equivalent:
#   sub = context.socket(zmq.SUB)
#   sub.connect("tcp://localhost:5555")
#   sub.setsockopt(zmq.SUBSCRIBE, b"")   ← had to explicitly opt in
#
# Three things ZMQ required that DDS doesn't:
#
#   1. sub.connect("tcp://localhost:5555")
#      — you had to know the address. DDS discovers it.
#
#   2. setsockopt(zmq.SUBSCRIBE, b"")
#      — ZMQ SUB sockets receive NOTHING by default.
#        You had to explicitly subscribe to a topic filter.
#        b"" means "accept everything" — a catch-all.
#        In DDS, creating a DataReader for a topic IS the subscription.
#        No separate opt-in step. No filter syntax to get wrong.
#
#   3. The connect/subscribe order mattered in ZMQ.
#      Connect before subscribe or you'd miss messages.
#      In DDS ordering doesn't matter — discovery is continuous.
# ─────────────────────────────────────────────────────────────────────────────
reader = DataReader(Subscriber(participant), ping_topic)
# from this moment DDS is matching this reader with any writer
# for "ping" on the network — automatically, in the background


# ── DataWriter — send pong echoes back ────────────────────────────────────────
# ZMQ equivalent:
#   pub = context.socket(zmq.PUB)
#   pub.bind("tcp://*:5556")
#
# In ZMQ the subscriber needed its OWN pub socket to echo back.
# It had to bind a NEW port (5556) that the publisher connected to.
# Two ports total. Two explicit sockets on the subscriber side.
# The subscriber had to be a server (bind) for the echo channel.
#
# In DDS the subscriber just declares a writer for the pong topic.
# No port. No bind. No server role.
# The publisher's DataReader for "pong" is matched automatically.
# Both sides are symmetric — neither is the server.
# ─────────────────────────────────────────────────────────────────────────────
writer = DataWriter(Publisher(participant), pong_topic)
# DDS is now matching this writer with the publisher's reader for "pong"
# no address exchanged, no port opened, no bind called


# ── ready signal ──────────────────────────────────────────────────────────────
# ZMQ equivalent: print("subscriber ready", flush=True)
#
# Same line, but in ZMQ this was meaningful synchronization signal —
# benchmark.py watched for it before starting the publisher subprocess
# because ZMQ had no discovery. "ready" meant "the socket is bound,
# you can connect now."
#
# In DDS this is just a human-readable log line.
# The actual readiness signal is the DDS discovery handshake happening
# in the background — the publisher won't successfully write until
# its participant has discovered this participant and matched the topics.
# ─────────────────────────────────────────────────────────────────────────────
print("dds subscriber ready", flush=True)


# ── echo loop ─────────────────────────────────────────────────────────────────
# ZMQ equivalent:
#   while True:
#       frames = sub.recv_multipart()    ← blocked here
#       pub.send_multipart(frames)       ← echo raw frames back
#
# ZMQ version was 2 lines inside the loop. Clean and simple.
# The price: recv_multipart() blocked the thread completely.
# Nothing else could happen while waiting — no heartbeat,
# no monitoring, no handling multiple topics simultaneously.
#
# DDS version is slightly more verbose because take() is non-blocking.
# The benefit: this same loop could handle 10 different topics
# simultaneously without threads. In a real robot node, one loop
# processes IMU, camera, lidar, and control topics all at once.
# ─────────────────────────────────────────────────────────────────────────────
while True:

    # ── take() — pull from the middleware's local cache ───────────────────────
    # ZMQ equivalent: frames = sub.recv_multipart()
    #
    # recv_multipart() → blocking, returns exactly one message, waits forever
    # take(10)         → non-blocking, returns 0-10 messages, returns immediately
    #
    # "local cache" is the key concept.
    # DDS received the UDP packets, deserialized them from CDR wire format
    # into PingMsg objects, and stored them in a local buffer called
    # the DataReader's History Cache (RTPS spec term).
    # take() drains that cache. If it's empty you get an empty list.
    # The network receive already happened — you're just picking up the mail.
    #
    # In ZMQ recv() IS the network receive — you block on the socket
    # until a packet arrives at the kernel buffer and is copied to you.
    # ─────────────────────────────────────────────────────────────────────────
    samples = reader.take(10)
    # samples is a list of PingMsg objects — already deserialized
    # ZMQ gave you raw bytes. DDS gives you typed objects.
    # No int(seq_b), no float(send_time_b), no manual parsing.

    for sample in samples:

        # ── echo the sample back unchanged ────────────────────────────────────
        # ZMQ equivalent: pub.send_multipart(frames)
        #   — echo raw bytes back, no understanding of content
        #
        # DDS: write the same PingMsg object to the pong topic.
        # Same data, same type, same seq and send_time preserved.
        # The publisher's reader will receive a PingMsg and read
        # sample.send_time to compute RTT — no parsing needed.
        #
        # We write the sample directly because it IS already a PingMsg.
        # No re-encoding. No frame reconstruction.
        # ─────────────────────────────────────────────────────────────────────
        writer.write(sample)
        # one line. same as ZMQ. but the object is typed, not raw bytes.

    # ── idle backoff ──────────────────────────────────────────────────────────
    # ZMQ equivalent: nothing — recv_multipart() handled this by blocking
    #
    # Since take() returns immediately when empty, without this sleep
    # we'd spin the CPU at 100% doing millions of empty take() calls/sec.
    # 0.1ms sleep = max 10,000 polls/sec = check every 0.1ms for new messages.
    # At 100Hz publish rate, messages arrive every 10ms.
    # We'll check ~100 times between messages. Plenty. CPU usage stays low.
    #
    # A cleaner solution is a DDS WaitSet — block until a message arrives,
    # exactly like ZMQ recv(). We'll keep polling here for simplicity
    # since it matches the structure of our ZMQ version.
    # ─────────────────────────────────────────────────────────────────────────
    if not samples:
        time.sleep(0.0001)   # 0.1ms — don't spin the CPU when idle