---
title: "How the PowerShell binding works"
weight: 80
---

# How the PowerShell binding works

This describes the shape of the `SubEtha` module: its two layers,
which operations are cmdlets and which are methods, and what happens
when a value crosses. To use the module, start at
[SubEtha from PowerShell](../../tutorial/powershell/).

## There is no C shim

Most ways of reaching native code from PowerShell go through something:
a C wrapper, a P/Invoke surface hand-written against a flattened API, a
command-line tool whose output is parsed. This binding does none of
that. The Rust library exports the cmdlets themselves, and a generated
managed shell declares them to the engine.

That has a consequence worth stating plainly: **the cmdlets are the
library**. `New-SubEthaRing` is not a script that shells out to
something; it is the Rust constructor with a PowerShell name on it.
There is no serialization format between the two, no text being parsed,
and no second implementation of the semantics that can drift from the
first.

It also explains what the module cannot do. It runs where its native
runs: the shipped folder carries natives for Windows x64, Linux x64 and
macOS arm64, and a new platform is a compile, not a configuration.

## Two layers, because calls and pipelines cost different things

PowerShell has two ways to invoke something and they are not priced
alike. Running a cmdlet costs the pipeline's per-record work. Calling a
method on an object costs the host's own method invocation. On a
Ryzen 9 7900X those are 1712 ns and 1907 ns respectively in
PowerShell 7, and 7955 ns and 651 ns in Windows PowerShell: the same
two operations, in opposite orders, differing by more than tenfold.

The module splits its surface by what an operation is for:

- Cmdlets obtain a structure, which happens once. `New-SubEthaRing`
  creates the file when it is absent and attaches when it is present;
  `Open-SubEthaRing` insists it already exists. Being cmdlets, they get
  parameter binding, `-ErrorAction`, tab completion and help for free,
  and their cost is paid once rather than per item.
- Methods operate on it, which happens constantly.
  `$ring.Send($producer, $bytes)` is one native call plus the host's
  method invocation, with no pipeline in the way.
- The pipeline moves items when the script is a pipeline.
  `Send-SubEthaItem` and `Receive-SubEthaItem` move items through a
  pipeline, at a record's cost per item.

A batched call reaches 4.5 ns an item where a per-item pipeline record
costs 1712.

## A pin or a claim is an object

A `SlabPin` or `MapPin` holds a view of a versioned structure still
while writers carry on; a `LaneClaim` holds one lane of a laned map.
Each is an object with a `Release()` method, and a `finally` block
that calls it releases at a time the script chose.

A pin keeps the
structure it came from alive, so disposing the structure first does not
pull the mapping out from under a reader. The mapping goes when the
last borrower does, not when the owner object is disposed. Inside the
binding this is enforced by declaration order, because Rust drops
fields in the order they are declared.

## What crossing costs, and why byte[] is special

A `byte[]` argument is pinned where it lies rather than copied, and a
`byte[]` result is filled through one pin. That is why the packed
shapes exist and why they are an order of magnitude faster than
anything else: `PushPacked` hands the native one pinned buffer holding
a thousand items, and no managed object is constructed per item at all.

Everything else converts. A string is taken as its UTF-8 bytes. Another
array of numbers is converted element by element. An unsigned integer
crosses as a `ulong`. A tuple comes back as a small record class, a
guard as an object, and an absent value as `$null`.

The asymmetry between a pinned buffer and a converted array is the
whole performance story of the binding. Wherever the surface offers a
packed form, it is offering to skip the conversion.

## A refusal is a return value

The surface returns `$false` for a full ring, `$null` for an empty one,
`0` for a sweep that freed nothing. None of those raises an error, so a
read loop needs no `try` around it, and `-ErrorAction Stop` turns real
faults into exceptions without also catching a ring that is briefly
empty.

Errors that do occur carry an id beginning `SubEtha`, so a script can
tell a lagged subscriber from a closed ring without matching on message
text.

## A condition wait is a cmdlet

`Wait-SubEthaCondition` is a cmdlet, where every other operation on the
condition variable is a method. Its condition is a script block, and a
script block can only be evaluated on the pipeline thread; a method
called from inside a native wait has no pipeline thread to run it on.
As a cmdlet, the wait runs where the engine can evaluate the block,
from inside the wait rather than by polling around it.

## One folder, two hosts, three platforms

The module ships a shell for each host and a native for each platform:

```
net10.0/                      PowerShell 7
netstandard2.0/               Windows PowerShell 5.1
runtimes/win-x64/native/      subetha_pwrs.dll
runtimes/linux-x64/native/    libsubetha_pwrs.so
runtimes/osx-arm64/native/    libsubetha_pwrs.dylib
```

The `.psm1` selects the shell for the host it is imported into and
loads the native beside it. Nothing is chosen by the caller.

Both shells are compiled against reference assemblies fetched from
NuGet rather than against the PowerShell doing the build, so every
machine builds the same bytes. The Windows PowerShell shell targets
.NET Standard 2.0. The PowerShell 7 shell targets .NET 8 and the
`System.Management.Automation` 7.4.0 reference, so it loads in
PowerShell 7.4 and later; `net10.0` is its folder's name, not the .NET
it needs. On an older PowerShell 7 the module's script
stops the import with a line naming the PowerShell it needs.

Only the native differs per platform, so each is built on its own
machine and `cargo pwrs merge` folds the folders into one. The merge
requires the manifests to be byte-identical, which is how it proves the
two builds describe the same module rather than two that happen to
share a name.

## Where to go next

- [The reference](../../reference/subetha-pwrs/) for the surface this
  describes.
- [Make it fast](../../how-to/powershell/make-it-fast/) to act on the
  cost model above.
- [Concurrency and safety](../concurrency-and-safety/) for the
  guarantees underneath, which are the same whichever binding reaches
  them.
