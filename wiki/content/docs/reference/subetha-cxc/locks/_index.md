---
title: "Rate Limits & Clocks"
weight: 250
sidebar:
  open: true
---

# Cross-process rate limits and logical clocks

Rate-limiting and logical clocks.

| Primitive | Shape |
|---|---|
| [Shared Rate Limiter](shared-rate-limiter/) | Token-bucket rate limiter; shared budget across processes |
| [Shared Fence Clock](shared-fence-clock/) | Hybrid Logical Clock (HLC) for cross-process event ordering |

For the prose overview, see [shared-locks](../shared-locks/).
