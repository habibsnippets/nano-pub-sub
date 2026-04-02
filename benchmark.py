# benchmark.py
import subprocess, time, os, csv, sys
import statistics
import argparse
import matplotlib.pyplot as plt

os.makedirs("results", exist_ok=True)
os.makedirs("plots",   exist_ok=True)

# ── config ─────────────────────────────────────────────────
PAYLOAD_SIZES = [64, 1_024, 10_240, 102_400]
N_MESSAGES    = 1000
RATE_HZ       = 100

# ── which system are we benchmarking? ──────────────────────
parser = argparse.ArgumentParser()
parser.add_argument("--system", choices=["zmq", "dds"], default="zmq")
args = parser.parse_args()

# these three variables change everything downstream
# your old code defined them but then ignored them
PUB_SCRIPT       = "pub.py"      if args.system == "zmq" else "dds_pub.py"
SUB_SCRIPT       = "sub.py"     if args.system == "zmq" else "dds_sub.py"
SLEEP_BEFORE_PUB = 0.6                 if args.system == "zmq" else 2.0
OUTPUT_CSV       = f"results/{args.system}_latency.csv"
PLOT_PREFIX      = f"plots/{args.system}"

print(f"\nsystem      : {args.system}")
print(f"pub script  : {PUB_SCRIPT}")
print(f"sub script  : {SUB_SCRIPT}")
print(f"output csv  : {OUTPUT_CSV}")


def run_condition(payload_bytes, rate_hz=RATE_HZ, n=N_MESSAGES):
    # bug in your version: hardcoded "sub.py" and "pub.py" here
    # regardless of --system flag — DDS run would have launched ZMQ scripts
    sub_proc = subprocess.Popen(
        [sys.executable, SUB_SCRIPT],          # ← now uses the flag
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL
    )
    time.sleep(SLEEP_BEFORE_PUB)               # ← 0.6s for ZMQ, 2.0s for DDS

    pub_proc = subprocess.Popen(
        [sys.executable, PUB_SCRIPT,           # ← now uses the flag
         "--n",       str(n),
         "--payload", str(payload_bytes),
         "--rate-hz", str(rate_hz)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True
    )

    rtts  = []
    drops = 0
    for line in pub_proc.stdout:
        line = line.strip()
        if line.startswith("seq"):
            continue
        if line.startswith("#drops"):
            drops = int(line.split("=")[1])
            continue
        try:
            seq, rtt = line.split(",")
            rtts.append(float(rtt))
        except ValueError:
            pass

    pub_proc.wait()
    sub_proc.terminate()
    sub_proc.wait()

    return rtts, drops


def summarise(rtts, label, drops):
    s = sorted(rtts)
    n = len(s)
    print(f"\n{'─'*50}")
    print(f"  {args.system.upper()} — {label}")
    print(f"  n={n}  drops={drops}")
    print(f"  median  {statistics.median(s):.3f} ms")
    print(f"  p95     {s[int(0.95*n)]:.3f} ms")
    print(f"  p99     {s[int(0.99*n)]:.3f} ms")
    print(f"  max     {max(s):.3f} ms")
    return {
        "label":  label,
        "median": statistics.median(s),
        "p95":    s[int(0.95*n)],
        "p99":    s[int(0.99*n)],
        "max":    max(s),
        "drops":  drops,
        "rtts":   rtts,
    }


# ── run the sweep ──────────────────────────────────────────
all_results = []
all_raw     = []

for size in PAYLOAD_SIZES:
    label = f"{size//1024}KB" if size >= 1024 else f"{size}B"
    print(f"\nrunning: {args.system.upper()} payload={label} @ {RATE_HZ}Hz ...")
    rtts, drops = run_condition(size, RATE_HZ)
    r = summarise(rtts, label, drops)
    all_results.append(r)
    all_raw.append((label, size, rtts, drops))


# ── save CSV ───────────────────────────────────────────────
# bug in your version: hardcoded "results/zmq_latency.csv"
# DDS run would have overwritten ZMQ results
with open(OUTPUT_CSV, "w", newline="") as f:    # ← now uses the flag
    w = csv.writer(f)
    w.writerow(["label", "payload_bytes", "seq", "rtt_ms"])
    for label, size, rtts, _ in all_raw:
        for i, rtt in enumerate(rtts):
            w.writerow([label, size, i, f"{rtt:.4f}"])

print(f"\nCSV saved to {OUTPUT_CSV}")


# ── plots ──────────────────────────────────────────────────
# bug in your version: plot titles and filenames hardcoded to "ZMQ"
# DDS plots would have been saved with ZMQ titles
COLORS = ["#1D9E75", "#378ADD", "#EF9F27", "#D85A30"]
SYS    = args.system.upper()

# plot 1: overlaid histograms
fig, ax = plt.subplots(figsize=(10, 5))
for r, color in zip(all_results, COLORS):
    ax.hist(r["rtts"], bins=60, alpha=0.55, label=r["label"],
            color=color, edgecolor="none")
ax.set_xlabel("RTT (ms)")
ax.set_ylabel("count")
ax.set_title(f"{SYS} round-trip latency distribution — payload sweep")
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig(f"{PLOT_PREFIX}_latency_hist.png", dpi=150)
print(f"saved {PLOT_PREFIX}_latency_hist.png")

# plot 2: percentile bar chart
fig, ax = plt.subplots(figsize=(10, 5))
labels  = [r["label"]  for r in all_results]
medians = [r["median"] for r in all_results]
p95s    = [r["p95"]    for r in all_results]
p99s    = [r["p99"]    for r in all_results]

x = range(len(labels))
w = 0.25
ax.bar([i - w for i in x], medians, width=w, label="median", color="#1D9E75")
ax.bar([i     for i in x], p95s,    width=w, label="p95",    color="#EF9F27")
ax.bar([i + w for i in x], p99s,    width=w, label="p99",    color="#D85A30")
ax.set_xticks(list(x))
ax.set_xticklabels(labels)
ax.set_ylabel("RTT (ms)")
ax.set_title(f"{SYS} latency percentiles — payload sweep")
ax.legend()
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig(f"{PLOT_PREFIX}_latency_percentiles.png", dpi=150)
print(f"saved {PLOT_PREFIX}_latency_percentiles.png")

# plot 3: RTT over time
fig, axes = plt.subplots(2, 2, figsize=(12, 7), sharey=False)
axes = axes.flatten()
for i, (r, color) in enumerate(zip(all_results, COLORS)):
    axes[i].plot(r["rtts"], color=color, linewidth=0.6, alpha=0.8)
    axes[i].axhline(r["median"], color="black", linewidth=1,
                    linestyle="--", label=f"median {r['median']:.2f}ms")
    axes[i].axhline(r["p99"],    color="red",   linewidth=0.8,
                    linestyle=":",  label=f"p99 {r['p99']:.2f}ms")
    axes[i].set_title(r["label"])
    axes[i].set_xlabel("message seq")
    axes[i].set_ylabel("RTT (ms)")
    axes[i].legend(fontsize=8)
    axes[i].grid(alpha=0.3)
fig.suptitle(f"{SYS} RTT over time — payload sweep", fontsize=13)
plt.tight_layout()
plt.savefig(f"{PLOT_PREFIX}_latency_timeseries.png", dpi=150)
print(f"saved {PLOT_PREFIX}_latency_timeseries.png")

plt.show()
print("\ndone.")