---
title: "Fork Arena"
weight: 30
---

Fixed-size elements in shared memory behind handles that fork in one
step. A fork costs one record and one 16-byte swap however many elements
the handle holds, and the two handles share every element until one of
them writes: a write copies only the chunk it lands in and the table
nodes above it. A handle freezes into a snapshot that any process attaches
to through a numbered root slot, a snapshot thaws back into a handle, and
an arena made for it also takes shared handles, several of which write
the same elements at once across threads and processes.

## Forking and publishing a snapshot

Each program pushes the numbers 0 to 999, forks the handle, writes 3000
over element 3 on one side, then freezes that side, publishes it in root
slot 0 and reads it back through a second open of the arena.

{{< tabs >}}

{{< tab name="Rust" >}}
```rust {filename="src/main.rs"}
use subetha::cxc::fork_arena::ForkArena;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arena = ForkArena::<u64>::create("arena", ForkArena::<u64>::config())?;
    let mut handle = arena.handle()?;
    for n in 0..1000u64 {
        handle.push(n)?;
    }
    println!("before the fork: {} elements", handle.len());
    let mut twin = handle.fork()?;
    twin.set(3, 3000)?;
    let written = *twin.get(3)?.ok_or("no element 3")?;
    let kept = *handle.get(3)?.ok_or("no element 3")?;
    println!("after a write on one side: {written} and {kept}");
    twin.freeze()?.publish(0)?;
    let other = ForkArena::<u64>::open("arena", ForkArena::<u64>::config())?;
    let reader = other.attach(0)?.ok_or("nothing in root slot 0")?;
    let third = *reader.get(3)?.ok_or("no element 3")?;
    println!("root slot 0 holds {} elements; element 3 is {third}", reader.len());
    Ok(())
}
```
{{< /tab >}}

{{< tab name="Python" >}}
```python {filename="fork.py"}
import subetha

arena = subetha.ForkArena("arena", format="<Q", alignment=8)
with arena.handle() as handle:
    handle.push_many(range(1000))
    print(f"before the fork: {len(handle)} elements")
    twin = handle.fork()
    twin.set(3, 3000)
    print(f"after a write on one side: {twin.get(3)} and {handle.get(3)}")
    twin.freeze().publish(0)
other = subetha.ForkArena.open("arena", format="<Q", alignment=8)
with other.attach(0) as reader:
    print(f"root slot 0 holds {len(reader)} elements; element 3 is {reader.get(3)}")
```
{{< /tab >}}

{{< tab name="PowerShell" >}}
```powershell {filename="fork.ps1"}
Import-Module SubEtha

$arena = New-SubEthaForkArena -Path arena -ElementType UInt64 -Alignment 8
$handle = $arena.Handle()
$null = $handle.PushMany(@(0..999))
"before the fork: $($handle.Count()) elements"
$twin = $handle.Fork()
$twin.Set(3, 3000)
"after a write on one side: $($twin.Get(3)) and $($handle.Get(3))"
$frozen = $twin.Freeze()
$frozen.Publish(0)
$other = Open-SubEthaForkArena -Path arena -ElementType UInt64 -Alignment 8
$reader = $other.Attach(0)
"root slot 0 holds $($reader.Count()) elements; element 3 is $($reader.Get(3))"
$reader.Dispose(); $other.Dispose(); $frozen.Dispose(); $twin.Dispose(); $handle.Dispose(); $arena.Dispose()
```
{{< /tab >}}

{{< tab name="C" >}}
```c {filename="fork.c"}
#include "subetha.h"
#include <stdint.h>
#include <stdio.h>

static int fail(const char *what, int32_t rc) {
    char detail[256];
    subetha_last_error_detail(detail, sizeof detail);
    fprintf(stderr, "%s: %s (%s)\n", what, subetha_strerror(rc), detail);
    return 1;
}

int main(void) {
    int32_t rc = subetha_init(SUBETHA_MODE_STRICT);
    if (rc != SUBETHA_OK) return fail("init", rc);

    subetha_fork_arena_config config;
    if ((rc = subetha_fork_arena_config_default(8, 8, &config)) != SUBETHA_OK) return fail("config", rc);
    subetha_handle arena, handle, twin, frozen, other, reader;
    if ((rc = subetha_fork_arena_create("arena", &config, SUBETHA_MODE_STRICT, &arena)) != SUBETHA_OK)
        return fail("create", rc);
    if ((rc = subetha_fork_arena_handle(arena, &handle)) != SUBETHA_OK) return fail("handle", rc);

    uint64_t numbers[1000];
    for (uint64_t n = 0; n < 1000; n++) numbers[n] = n;
    size_t done, got;
    if ((rc = subetha_fork_handle_push_many(handle, (const uint8_t *)numbers, 8, 8, 1000, &done)) != SUBETHA_OK)
        return fail("push", rc);
    uint64_t len, written, kept;
    if ((rc = subetha_fork_handle_len(handle, &len)) != SUBETHA_OK) return fail("len", rc);
    printf("before the fork: %llu elements\n", (unsigned long long)len);

    if ((rc = subetha_fork_handle_fork(handle, &twin)) != SUBETHA_OK) return fail("fork", rc);
    uint64_t value = 3000;
    if ((rc = subetha_fork_handle_set(twin, 3, (const uint8_t *)&value, 8)) != SUBETHA_OK) return fail("set", rc);
    if ((rc = subetha_fork_handle_get(twin, 3, (uint8_t *)&written, 8, &got)) != SUBETHA_OK) return fail("get", rc);
    if ((rc = subetha_fork_handle_get(handle, 3, (uint8_t *)&kept, 8, &got)) != SUBETHA_OK) return fail("get", rc);
    printf("after a write on one side: %llu and %llu\n", (unsigned long long)written, (unsigned long long)kept);

    if ((rc = subetha_fork_handle_freeze(twin, &frozen)) != SUBETHA_OK) return fail("freeze", rc);
    if ((rc = subetha_fork_snapshot_publish(frozen, 0)) != SUBETHA_OK) return fail("publish", rc);
    if ((rc = subetha_fork_arena_open("arena", &config, SUBETHA_MODE_STRICT, &other)) != SUBETHA_OK)
        return fail("open", rc);
    if ((rc = subetha_fork_arena_attach(other, 0, &reader)) != SUBETHA_OK) return fail("attach", rc);
    if (reader == SUBETHA_HANDLE_NONE) return fail("nothing in root slot 0", rc);
    if ((rc = subetha_fork_snapshot_len(reader, &len)) != SUBETHA_OK) return fail("len", rc);
    if ((rc = subetha_fork_snapshot_get(reader, 3, (uint8_t *)&value, 8, &got)) != SUBETHA_OK) return fail("get", rc);
    printf("root slot 0 holds %llu elements; element 3 is %llu\n", (unsigned long long)len, (unsigned long long)value);

    subetha_handle all[] = {reader, other, frozen, twin, handle, arena};
    for (size_t i = 0; i < sizeof all / sizeof all[0]; i++)
        if ((rc = subetha_handle_destroy(all[i])) != SUBETHA_OK) return fail("destroy", rc);
    return subetha_shutdown();
}
```
{{< /tab >}}

{{< /tabs >}}

```text {filename="Output"}
before the fork: 1000 elements
after a write on one side: 3000 and 3
root slot 0 holds 1000 elements; element 3 is 3000
```

## What each surface calls it

| | Rust | Python | PowerShell | C |
|---|---|---|---|---|
| obtain, making it when absent | `RawForkArena::create`, `ForkArena::<T>::create` | `ForkArena(path, ...)` | `New-SubEthaForkArena` | `subetha_fork_arena_create` |
| attach, the files there | `open` | `ForkArena.open` | `Open-SubEthaForkArena` | `subetha_fork_arena_open` |
| make afresh | `reset` | `ForkArena.reset` | `New-SubEthaForkArena -Reset` | `subetha_fork_arena_reset` |
| remove the files | `unlink` | `ForkArena.unlink` | `Remove-SubEthaForkArena` | `subetha_fork_arena_unlink` |
| a new handle | `handle` | `handle()` | `Handle()` | `subetha_fork_arena_handle` |
| fork, freeze, thaw | `fork`, `freeze`, `thaw` | the same | `Fork()`, `Freeze()`, `Thaw()` | `subetha_fork_handle_fork`, `subetha_fork_handle_freeze`, `subetha_fork_snapshot_thaw` |
| publish, attach | `publish`, `attach`, `attach_shared` | the same | `Publish()`, `Attach()`, `AttachShared()` | `subetha_fork_snapshot_publish`, `subetha_fork_arena_attach`, `subetha_fork_arena_attach_shared` |
| a shared handle | `share`, `share_again` | the same | `Share()`, `ShareAgain()` | `subetha_fork_handle_share`, `subetha_shared_fork_handle_share_again` |
| release what dead processes held | `sweep` | `sweep()` | `Sweep()` | `subetha_fork_arena_sweep` |

Rust's `ForkArena<T>` takes any `T: Copy` and fixes the element's size and
alignment, the chunk bytes and the fanout from its type. Elsewhere an
element is bytes of the size the arena was made with, or, given a Python
`struct` format such as `"<Q"` or a PowerShell `-ElementType` list such as
`UInt64` or `Double, UInt32`, the values those fields pack: a number for
one field, a tuple or an array for several. The format is the program's
reading of the bytes and is not stored in the files, so every process
must name the same one, and the same alignment.

## Handles and records

Every handle, snapshot and attached reader owns a token record in the
arena, and every node and chunk carries the token of the record that made
it. A handle writes in place only what carries its own token; anything
else on the path it copies, stamps and installs first. A fork retires the
handle's record and hands out two child records with one swap of the
parent's head, so nothing either child can reach is written by anyone
again; a handle whose record owns nothing it reaches keeps its record,
and the fork gets one beside it under the same parent.

A record with no child records, no root slot naming it and no holder is
freed, its nodes and chunks with it. Python's `with` block, PowerShell's
`Dispose()` and C's `subetha_handle_destroy` release a handle's record;
a record a killed process held is released by `sweep`, which judges a
holder by its pid and process start time, so a reused pid never keeps a
dead holder's record.

## Compaction and what is retained

A handle counts the chunks it copied from chunks its ancestors own. Once
that count reaches `compact_percent` of the chunks it reaches, 100 by
default, its next write copies everything it reaches into a fresh record
with no parent and gives up the old one, so ancestors nothing else keeps
are freed.

Measured on one Windows host, release build, with a handle reaching 2,048
live chunks and each round making a fork, dropping it and writing one
random element:

| Rounds | Records | Nodes | Chunks |
|---:|---:|---:|---:|
| 0 | 1 | 33 | 2,048 |
| 10 | 11 | 53 | 2,058 |
| 100 | 101 | 233 | 2,148 |
| 1,000 | 1,001 | 2,033 | 3,048 |
| 10,000 | 1,805 | 3,641 | 3,852 |
| 100,000 | 1,649 | 3,329 | 3,696 |
| 1,000,000 | 89 | 209 | 2,136 |

A shared handle in the same loop retained the same plus one record.

## Shared handles

An arena made with `shared` set carries a claim word, a head and two
buffers in every chunk. A write through a shared handle claims the chunk
it lands in, writes the idle buffer and flips the head, so a reader
copies between two reads of the head and never waits; a writer waits only
on another writer's one write to the same chunk, and takes over a claim
whose holder has died. Each thread takes its own handle with
`share_again`; calls on one handle from several threads take turns. A
fork of a shared handle waits out the writes in flight and hands out a
single-writer handle holding what the shared one held, while the shared
handles go on writing.
