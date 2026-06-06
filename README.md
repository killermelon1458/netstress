# Netstress Python Network Test Harness

**Script:** `netstress.py`  
**Version documented:** 1.0.0  
**Primary purpose:** repeatable LAN/switch stability testing using Python-controlled probes plus optional `iperf3` load generation.

---

## 1. Overview

`netstress.py` is a cross-platform network stress and stability test harness designed to diagnose LAN problems that are not visible in a basic speed test.

The script can run in two roles:

- **Server mode**: starts TCP and UDP echo services and optionally starts an `iperf3` server.
- **Client/controller mode**: runs continuous TCP/UDP probes, schedules throughput/load tests, records raw data, and prints an automatic PASS/WARN/FAIL summary.

The design goal is to detect issues such as:

- packet loss
- latency spikes
- TCP stalls
- TCP disconnects
- UDP jitter
- UDP packet loss
- throughput collapse
- link/interface error counter changes
- failures that appear only under sustained or bidirectional load

This is especially useful for testing questionable Ethernet switches where normal LAN throughput appears fine, but real-time applications such as games, streaming, remote desktop, or self-hosted services behave unreliably.

---

## 2. What This Script Is and Is Not

### This script is good for

- Comparing a suspect switch against a known-good switch.
- Running repeatable quick, soak, and overnight tests.
- Detecting brief latency spikes and packet loss while bandwidth load is active.
- Collecting raw JSONL logs for later analysis.
- Running Linux-first tests with possible Windows clients/servers later.
- Testing one client against one or more server devices.

### This script is not a guarantee that a network is perfect

A passing result does **not** prove the switch or network is flawless. It only means the script did not detect a failure during that run.

The best use of this tool is comparative:

```text
Direct cable        -> expected to pass
Known-good switch   -> expected to pass
Suspect switch      -> compare against controls
```

If the suspect switch fails while the direct cable and known-good switch pass, that is strong evidence that the suspect switch is the problem.

---

## 3. Requirements

## 3.1 Required

- Python 3.8 or newer
- Two or more devices with Ethernet
- Basic IP connectivity between the test devices

## 3.2 Strongly Recommended

- `iperf3`

The Python probes work without `iperf3`, but the heavy bandwidth/load tests require it.

### Install on Debian/Ubuntu

```bash
sudo apt update
sudo apt install -y iperf3
```

### Windows

Install `iperf3.exe` and either:

1. Put it in `PATH`, or
2. Pass the path manually:

```powershell
python netstress.py client --servers 10.77.77.1 --iperf3 C:\path\to\iperf3.exe
```

---

## 4. Recommended Test Topology

For clean switch testing, isolate the test network.

```text
Client/controller  <── Ethernet ──>  switch under test  <── Ethernet ──>  server
```

Do not connect the switch to the internet/router during the test unless the test specifically requires that.

Recommended temporary static IPs:

```text
Server: 10.77.77.1/24
Client: 10.77.77.2/24
Gateway: none
DNS: none
```

A router is not required when two devices are on the same subnet and connected through a switch.

---

## 5. Temporary Linux Static IP Setup

Find the Ethernet interface name:

```bash
ip -br link
ip -br addr
```

Example server setup:

```bash
sudo ip addr add 10.77.77.1/24 dev eth0
sudo ip link set eth0 up
```

Example client setup:

```bash
sudo ip addr add 10.77.77.2/24 dev eth0
sudo ip link set eth0 up
```

Replace `eth0` with the actual interface name.

These changes are temporary and will usually disappear after reboot or network reconnection.

---

## 6. Basic Usage

## 6.1 Start the Server

On the server machine:

```bash
python3 netstress.py server
```

Default server ports:

```text
iperf3:   5201
TCP echo: 5202
UDP echo: 5203
```

The server will print its active ports and log directory.

## 6.2 Run a Quick Client Test

On the client/controller machine:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick
```

If testing on Linux and you know the Ethernet interface name, include it:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick --iface eth0
```

The `--iface` option allows the script to collect additional interface/link information before and after the test.

---

## 7. Test Profiles

The script supports three profiles:

```text
quick
soak
stress
```

## 7.1 Quick Profile

Command:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick
```

Purpose:

- Fast switch comparison
- Basic failure detection
- First test to run on any setup

Typical use:

```text
1. Run quick profile with direct cable.
2. Run quick profile with known-good switch.
3. Run quick profile with suspect switch.
```

Included steps:

```text
idle baseline
TCP forward iperf3
TCP reverse iperf3
TCP bidirectional iperf3
TCP parallel streams
UDP 100M iperf3
UDP 500M iperf3
```

Python TCP and UDP probes run continuously during the test unless disabled.

## 7.2 Soak Profile

Command:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile soak
```

Purpose:

- Medium-length reliability testing
- Better chance of catching intermittent faults than `quick`

The default step length is 900 seconds, or 15 minutes.

Override step length:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile soak --step-seconds 300
```

That runs 5-minute steps instead of 15-minute steps.

## 7.3 Stress Profile

Command:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile stress
```

Purpose:

- Overnight testing
- Long-term switch stability checks
- Heat/time/intermittent failure detection

The stress profile loops until stopped.

Stop with:

```text
Ctrl+C
```

After stopping, the script still writes logs and prints a summary.

Recommended overnight command:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile stress --iface eth0
```

---

## 8. Multi-Device Testing

The client/controller can test multiple servers at once.

Start server mode on each target device:

```bash
python3 netstress.py server
```

Then run the client/controller against all of them:

```bash
python3 netstress.py client --servers 10.77.77.1,10.77.77.2,10.77.77.3 --profile stress
```

This is useful for testing switch behavior with more than two active devices.

Use this only after the simpler two-device test is working. Multi-device testing adds complexity and can make failures harder to interpret.

---

## 9. Command Reference

## 9.1 Server Mode

```bash
python3 netstress.py server [options]
```

Common options:

```text
--host              Bind address. Default: 0.0.0.0
--tcp-echo-port     TCP echo port. Default: 5202
--udp-echo-port     UDP echo port. Default: 5203
--iperf-port        iperf3 server port. Default: 5201
--iperf3            Path to iperf3/iperf3.exe
--no-iperf          Do not start iperf3 server
--outdir            Output directory. Default: netstress-results
--run-name          Custom run folder name
```

Example:

```bash
python3 netstress.py server --host 0.0.0.0 --iperf-port 5201
```

Server mode starts:

- Python TCP echo service
- Python UDP echo service
- optional `iperf3 -s`

## 9.2 Client Mode

```bash
python3 netstress.py client --servers SERVER[,SERVER2,...] [options]
```

Required:

```text
--servers           Comma-separated server IPs/hostnames
```

Common options:

```text
--profile                         quick, soak, or stress. Default: quick
--step-seconds                    Step duration for soak/stress. Default: 900
--tcp-echo-port                   TCP echo port. Default: 5202
--udp-echo-port                   UDP echo port. Default: 5203
--iperf-port                      iperf3 port. Default: 5201
--iperf3                          Path to iperf3/iperf3.exe
--no-iperf                        Skip iperf3 load tests
--no-udp-probe                    Disable Python UDP probe
--no-tcp-probe                    Disable Python TCP heartbeat
--udp-probe-pps                   UDP probe packets per second per server. Default: 10
--tcp-heartbeat-interval-ms       TCP heartbeat interval. Default: 100
--probe-timeout-ms                Probe timeout. Default: 1000
--udp-payload-bytes               UDP probe payload size. Default: 64
--expected-mbps                   Expected throughput for classification. Default: 900
--iface                           Interface name for OS counter collection
--outdir                          Output directory. Default: netstress-results
--run-name                        Custom run folder name
```

Example with custom expectations:

```bash
python3 netstress.py client \
  --servers 10.77.77.1 \
  --profile quick \
  --expected-mbps 900 \
  --iface eth0
```

If testing a 100 Mbps switch or device, adjust expected throughput:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick --expected-mbps 90
```

If you do not want throughput classification:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick --expected-mbps 0
```

---

## 10. Output Files

Each run creates a folder under:

```text
netstress-results/
```

The most important files are:

```text
events.jsonl          Raw event log
summary.json          Machine-readable summary
iperf_*.json          Raw iperf3 JSON output
iperf_*.stderr.txt    iperf3 stderr output
config.json           Client test configuration
system_before.json    System/interface information before the test
system_after.json     System/interface information after the test
```

Server mode creates:

```text
server-events.jsonl
server-config.json
```

## 10.1 `events.jsonl`

This is the main raw event log. Each line is a JSON object.

Example event types:

```text
udp_probe_send
udp_probe_recv
udp_probe_lost
tcp_heartbeat_recv
tcp_heartbeat_timeout
tcp_heartbeat_disconnect
iperf_start
iperf_result
step_start
step_end
client_end
```

JSON Lines format is used so large overnight logs remain append-friendly and easy to process.

## 10.2 `summary.json`

Contains:

- final classification
- probe summaries
- iperf result summaries
- paths to raw files
- configuration
- start/end timestamps

This file is suitable for later comparison between switches.

---

## 11. Interpreting Results

The final summary prints an overall result:

```text
PASS
WARN
FAIL
```

## 11.1 PASS

No major red flags were detected.

This does not prove the network is perfect. It only means the test did not detect a failure during that run.

## 11.2 WARN

Something suspicious happened, but not necessarily enough to convict the switch.

Examples:

- nonzero TCP retransmits
- small amount of UDP packet loss
- latency spike above warning threshold
- lower-than-expected throughput
- possible iperf interval collapse

A WARN should usually be retested.

## 11.3 FAIL

A significant fault was detected.

Examples:

- TCP heartbeat disconnect
- TCP heartbeat timeout
- UDP probe loss above threshold
- severe latency spike
- severe iperf throughput collapse
- high UDP load packet loss
- high TCP retransmit count
- iperf3 test failure

A FAIL is meaningful only when controls are clean. If direct cable, known-good switch, and suspect switch all fail, the problem may be the device, cable, NIC, driver, OS, or test configuration.

---

## 12. Best Test Methodology

Use controls.

Recommended order:

```text
1. Direct cable between client and server
2. Known-good switch
3. Suspect switch
4. Suspect switch again with different cables
```

Use the same:

- two test machines
- static IPs
- test profile
- expected Mbps value
- ports
- cable pair when possible

Then swap cables only after you see a suspicious result.

## 12.1 What Convicts a Switch

A switch is strongly suspect if:

```text
Direct cable:      PASS
Known-good switch: PASS
Suspect switch:    WARN/FAIL
```

Especially if the suspect switch shows:

- TCP heartbeat timeouts
- TCP heartbeat disconnects
- UDP probe packet loss
- latency spikes under load
- bidirectional throughput collapse
- interface error counters increasing
- link speed changes or renegotiation

## 12.2 What Does Not Convict a Switch

The result is inconclusive if:

```text
Direct cable also fails
Known-good switch also fails
Different tests fail randomly without a pattern
Only near-line-rate UDP fails
The test devices are on Wi-Fi
The devices are still connected to unrelated networks
```

Near-line-rate UDP loss is especially tricky. UDP at 900 Mbps on a 1 Gbps link may fail due to sender/receiver limitations, pacing, CPU, or OS behavior. Loss at 50 Mbps or 100 Mbps is much more meaningful.

---

## 13. Minecraft-Relevant Testing

Minecraft Java Edition primarily uses TCP. Minecraft Bedrock Edition primarily uses UDP.

For Java-like behavior, the most relevant signal is:

```text
TCP heartbeat stalls, timeouts, or disconnects
```

For Bedrock-like behavior, the most relevant signal is:

```text
UDP probe loss and jitter
```

The most useful combined test is:

```text
Continuous TCP/UDP probes while iperf3 generates rotating load.
```

This can expose a switch that passes a simple speed test but causes short stalls or packet loss during real traffic.

---

## 14. Troubleshooting

## 14.1 Client Cannot Connect to Server

Check that the server is running:

```bash
python3 netstress.py server
```

Check basic reachability:

```bash
ping 10.77.77.1
```

Check that both devices are on the same subnet:

```text
Server: 10.77.77.1/24
Client: 10.77.77.2/24
```

Check firewall rules. On Windows, the firewall may block Python or `iperf3`.

## 14.2 iperf3 Missing

If the client prints a warning that `iperf3` is missing, install it or pass a path:

```bash
python3 netstress.py client --servers 10.77.77.1 --iperf3 /usr/bin/iperf3
```

Without `iperf3`, the Python probes still run, but bandwidth stress tests are skipped.

## 14.3 iperf3 Server Port Already in Use

Default iperf3 port:

```text
5201
```

Use a different port:

Server:

```bash
python3 netstress.py server --iperf-port 5209
```

Client:

```bash
python3 netstress.py client --servers 10.77.77.1 --iperf-port 5209
```

## 14.4 Wrong Interface Name

If `--iface eth0` is wrong, Linux system counter collection may fail.

Find the correct name:

```bash
ip -br link
```

Common interface names:

```text
eth0
enp3s0
eno1
ens18
```

## 14.5 Results Show Low Throughput

Check:

- expected link speed
- cable quality
- NIC speed negotiation
- CPU load
- whether the device is actually using Ethernet
- whether VPN/Wi-Fi is active
- whether the switch is 100 Mbps instead of gigabit

On Linux:

```bash
ethtool eth0
```

Look for:

```text
Speed: 1000Mb/s
Duplex: Full
Link detected: yes
```

---

## 15. Recommended Practical Commands

## 15.1 Quick Comparison Test

Server:

```bash
python3 netstress.py server
```

Client:

```bash
python3 netstress.py client --servers 10.77.77.1 --profile quick --iface eth0 --run-name direct-cable-quick
python3 netstress.py client --servers 10.77.77.1 --profile quick --iface eth0 --run-name tplink-quick
python3 netstress.py client --servers 10.77.77.1 --profile quick --iface eth0 --run-name suspect-switch-quick
```

## 15.2 One-Hour-Style Soak Test

Use shorter steps for a practical medium test:

```bash
python3 netstress.py client \
  --servers 10.77.77.1 \
  --profile soak \
  --step-seconds 300 \
  --iface eth0 \
  --run-name suspect-switch-soak
```

## 15.3 Overnight Stress Test

```bash
python3 netstress.py client \
  --servers 10.77.77.1 \
  --profile stress \
  --step-seconds 900 \
  --iface eth0 \
  --run-name suspect-switch-overnight
```

Stop in the morning with:

```text
Ctrl+C
```

---

## 16. Exit Codes

Client mode exits with:

```text
0 = PASS
1 = WARN
2 = FAIL
```

Other fatal/internal errors may return different codes.

This makes the script usable in automation later.

---

## 17. Limitations

Important limitations:

- The script does not configure static IP addresses automatically.
- The script does not disable Wi-Fi, VPNs, or other network interfaces.
- The script cannot prove a network is perfect.
- Multi-server tests are useful but harder to interpret than two-device tests.
- Near-line-rate UDP failures are not always meaningful.
- Windows interface counter collection is best-effort.
- Linux interface counter collection depends on commands such as `ip` and optionally `ethtool`.
- `iperf3` JSON fields can vary by version, so the script uses best-effort parsing.

---

## 18. Recommended Workflow

Use this workflow for a suspect switch:

```text
1. Set static IPs on two Ethernet devices.
2. Run server mode on the target device.
3. Run quick profile over direct cable.
4. Run quick profile over known-good switch.
5. Run quick profile over suspect switch.
6. If suspect switch fails, repeat once with different cables.
7. If quick passes but suspicion remains, run stress profile overnight.
8. Compare summary.json and events.jsonl between runs.
```

Decision rule:

```text
If direct cable and known-good switch pass, but suspect switch repeatedly warns/fails,
remove the suspect switch from important network paths.
```

Do not waste time trying to repair or deeply explain a cheap unmanaged switch unless there is a specific learning goal. Replacement is usually the correct engineering decision.
