---
title: Explanation
linkTitle: Explanation
weight: 4
sidebar:
  open: true
---

How SubEtha's parts work and how they fit together.

- [Architecture overview](architecture/) - how the substrate, sidecar, and primitive families compose.
- [The frozen-handshake premise](frozen-handshake/) - why every primitive is one frozen handshake between two roles.
- [Concurrency and safety](concurrency-and-safety/) - thread- and process-safety, why you add no locks, what you are responsible for, and how the `AdaptiveRing` swaps shape under live readers / writers without blocking or losing items.
- [The MMF substrate](mmf-substrate/) - why one memory-mapped file gives cross-thread, cross-process, and disk-persistent semantics from one byte layout.
- [The observation pipeline](observation-pipeline/) - producer rings, the sidecar's drain and fold, and the policy step.
- [How the PowerShell binding works](powershell-binding/) - how it reaches Rust without a C shim, which operations are cmdlets and which are methods, what a `byte[]` does that other arguments do not, and how pins and claims are held.
- [How the Python binding works](python-binding/) - how it reaches Rust without a `ctypes` shim and what that costs, what the interpreter lock has to do with it, how its values are held, and which parts can be awaited.
- [Citations and references](citations/) - the published lock-free, probabilistic data-structure, and distributed-systems literature each named primitive comes from, with file paths into `crates/`.
