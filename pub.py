# publisher.py  (updated)
import zmq, time, argparse, sys

parser = argparse.ArgumentParser()
parser.add_argument("--n",       type=int,   default=1000)
parser.add_argument("--payload", type=int,   default=64)
parser.add_argument("--rate-hz", type=float, default=0)   # 0 = flood
args = parser.parse_args()

context = zmq.Context()

pub = context.socket(zmq.PUB)
pub.bind("tcp://*:5555")

sub = context.socket(zmq.SUB)
sub.connect("tcp://localhost:5556")
sub.setsockopt(zmq.SUBSCRIBE, b"")

time.sleep(0.5)

payload = b"x" * args.payload
interval = (1.0 / args.rate_hz) if args.rate_hz > 0 else 0

print("seq,rtt_ms", flush=True)   # CSV header

drops = 0
for seq in range(args.n):
    send_time = time.time_ns()
    pub.send_multipart([str(seq).encode(), str(send_time).encode(), payload])

    # non-blocking recv with timeout so we can detect drops
    if sub.poll(timeout=500):     # 500ms timeout
        sub.recv_multipart()
        recv_time = time.time_ns()
        rtt_ms = (recv_time - send_time) / 1_000_000
        print(f"{seq},{rtt_ms:.4f}", flush=True)
    else:
        drops += 1

    if interval > 0:
        time.sleep(interval)

print(f"#drops={drops}", flush=True)   # metadata line at end