---
name: talkdown-ice-on-a-core
description: "How to see why live talk-down ICE fails on a real core: tcpdump timings, a GST_DEBUG drop-in, iptables levers, and the test-name filter trap"
metadata:
  type: project
---

Live talk-down failing with `ended="no_audio"` (BUG-353) is an ICE problem the engine
does not log at info. What worked on the dev box:

- `tcpdump` on the core, filtered to UDP plus `tcp port 3478` plus the edge-gateway
  tunnel, gives the whole story: when the first `Binding` check leaves, when the
  RPC response carrying the SDP answer leaves (a burst over 1000 B on the tunnel), when
  the SFU's `Binding ok` replies arrive, and whether a `USE-CANDIDATE` check or a DTLS
  ClientHello ever follows.
- There is no runtime switch for GStreamer debug output. A systemd drop-in with
  `GST_DEBUG=webrtcbin:6,webrtcnice*:6,dtls*:5` and `GST_DEBUG_FILE=/run/nexus/<f>.log`
  plus an engine restart works; it logs ICE gathering and connection state changes.
  `NICE_DEBUG` / `G_MESSAGES_DEBUG` print nothing from libnice under this engine.
- To make a STUN/TURN discovery fail instantly, an iptables OUTPUT `DROP` works for UDP
  (`sendto` gets EPERM and libnice skips the item), but for TCP the kernel keeps retrying
  the SYN; use `REJECT --reject-with tcp-reset`. Dropped packets never reach tcpdump, so
  read `iptables -L OUTPUT -v` counters.
- libnice takes about 2 s to report gathering complete even with nothing to discover.
- The engine's live endpoint tests are named `talk_down_live_*`: a `cargo test talkdown`
  filter skips them. Run `cargo test -p nexus-engine --features gstreamer-webrtc talk_down_live`.
