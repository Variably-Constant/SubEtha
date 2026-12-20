# The plain containers and the pooled rings.
BeforeAll {
    . (Join-Path $PSScriptRoot 'Common.ps1')
    Import-SubEthaModule
    $script:dir = New-SubEthaScratch 'structures'
}

AfterAll {
    Remove-SubEthaScratch $script:dir
}

Describe 'SubEtha.Arena' {
    It 'interns strings and resolves them by reference' {
        $path = Join-Path $script:dir 'arena'
        $a = New-SubEthaArena -Path $path -CapacityBytes 4096
        $a.Writable | Should -BeTrue
        $a.CapacityBytes | Should -Be 4096
        $r = $a.Intern('hello')
        $a.Get($r) | Should -Be 'hello'
        $rb = $a.InternBytes([byte[]](1, 2, 3))
        $a.GetBytes($rb) | Should -Be @(1, 2, 3)
        $refs = $a.InternMany(@('x', 'y'))
        $refs.Count | Should -Be 2
        $a.GetMany($refs) | Should -Be @('x', 'y')
        $a.UsedBytes() | Should -BeGreaterThan 0
        $a.RemainingBytes() | Should -BeLessThan 4096
        $ro = Open-SubEthaArena -Path $path -CapacityBytes 4096 -ReadOnly
        $ro.Writable | Should -BeFalse
        $ro.Get($r) | Should -Be 'hello'
        $ro.Dispose()
        $a.Dispose()
    }

    It 'answers null when full' {
        $a = New-SubEthaArena -Path (Join-Path $script:dir 'arena-small') -CapacityBytes 64
        $null = $a.Intern('x')
        $null -eq $a.Intern(('y' * 200)) | Should -BeTrue
        $a.Dispose()
    }
}

Describe 'SubEtha.ForkArena' {
    It 'keeps what a handle holds apart from its fork' {
        $arena = New-SubEthaForkArena -Path (Join-Path $script:dir 'fork') -ElementType Int64
        $arena.ElementSize | Should -Be 8
        $arena.ElementType | Should -Be @('Int64')
        $h = $arena.Handle()
        $h.GetType().FullName | Should -Be 'SubEtha.ForkHandle'
        $h.ElementSize | Should -Be 8
        $h.PushMany(@(0..99)) | Should -Be 100
        $h.Count() | Should -Be 100
        $twin = $h.Fork()
        $h.Set(3, 30)
        $twin.Get(3) | Should -Be 3
        $h.Get(3) | Should -Be 30
        $null -eq $h.Get(100) | Should -BeTrue
        { $h.Set(100, 1) } | Should -Throw -ExpectedMessage '*index 100 is at or past the length*'
        $twin.Pop() | Should -Be 99
        $twin.Truncate(10)
        $packed = $twin.ReadRange(8, 5)
        $packed.Length | Should -Be 16
        [BitConverter]::ToInt64($packed, 8) | Should -Be 9
        $twin.Merge($h, 2, 5)
        $twin.Get(3) | Should -Be 30
        { $twin.Merge($twin, 0, 1) } | Should -Throw -ExpectedMessage '*merges from another handle*'
        $twin.Compact()
        $twin.Get(3) | Should -Be 30
        { $twin.Share() } | Should -Throw -ExpectedMessage '*made without Shared*'
        $twin.UsedUp() | Should -BeFalse
        $twin.Count() | Should -Be 10
        $twin.Dispose()
        $h.Dispose()
        $arena.Dispose()
    }

    It 'reads and writes several fields as an array and bytes as byte[]' {
        $pair = New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-pair') -ElementType Double, UInt32
        $pair.ElementSize | Should -Be 12
        $p = $pair.Handle()
        $p.Push(@(1.5, 3)) | Should -Be 0
        $p.Get(0) | Should -Be @(1.5, 3)
        { $p.Push(@(1.5)) } | Should -Throw -ExpectedMessage '*1 values for an element of 2 fields*'
        $raw = New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-raw') -ElementSize 4
        $r = $raw.Handle()
        $null = $r.Push([byte[]](1, 2, 3, 4))
        $r.Get(0) | Should -Be @(1, 2, 3, 4)
        { $r.Push([byte[]](1, 2)) } | Should -Throw -ExpectedMessage '*2 bytes for an element of 4*'
        { New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-none') -ErrorAction Stop } |
            Should -Throw -ExpectedMessage '*ElementSize or an ElementType*'
        { New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-odd') -ElementType Decimal -ErrorAction Stop } |
            Should -Throw -ExpectedMessage '*Decimal is not a type*'
        $p.Dispose(); $r.Dispose(); $pair.Dispose(); $raw.Dispose()
    }

    It 'publishes a snapshot that a second open reads and thaws' {
        $path = Join-Path $script:dir 'fork-snap'
        $arena = New-SubEthaForkArena -Path $path -ElementType Int32
        $h = $arena.Handle()
        $null = $h.PushMany(@(0..49))
        $frozen = $h.Freeze()
        $frozen.GetType().FullName | Should -Be 'SubEtha.ForkSnapshot'
        $h.UsedUp() | Should -BeTrue
        { $h.Count() } | Should -Throw -ExpectedMessage '*used this fork handle up*'
        $frozen.ElementSize | Should -Be 4
        $frozen.Count() | Should -Be 50
        $frozen.Publish(0)
        $other = Open-SubEthaForkArena -Path $path -ElementType Int32
        $null -eq $other.Attach(1) | Should -BeTrue
        $reader = $other.Attach(0)
        $reader.Get(49) | Should -Be 49
        $null -eq $reader.Get(50) | Should -BeTrue
        $reader.ReadRange(0, 2).Length | Should -Be 8
        $thawed = $reader.Thaw()
        $null = $thawed.Push(50)
        $thawed.Count() | Should -Be 51
        $frozen.Count() | Should -Be 50
        { Open-SubEthaForkArena -Path $path -ElementSize 8 -ErrorAction Stop } | Should -Throw
        { Open-SubEthaForkArena -Path (Join-Path $script:dir 'fork-absent') -ElementSize 8 -ErrorAction Stop } | Should -Throw
        $thawed.Dispose(); $reader.Dispose(); $frozen.Dispose(); $h.Dispose(); $other.Dispose(); $arena.Dispose()
    }

    It 'gives every shared handle one set of elements' {
        $arena = New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-shared') -ElementType UInt64 -Shared
        $arena.Shared | Should -BeTrue
        $arena.RootSlots | Should -Be 8
        $first = $arena.Handle().Share()
        $first.GetType().FullName | Should -Be 'SubEtha.SharedForkHandle'
        $first.ElementSize | Should -Be 8
        $first.Push(1) | Should -Be 0
        $second = $first.ShareAgain()
        $second.Set(0, 2)
        $first.Get(0) | Should -Be 2
        $second.Count() | Should -Be 1
        $first.Publish(1)
        $attached = $arena.AttachShared(1)
        $attached.Get(0) | Should -Be 2
        { $arena.Attach(1) } | Should -Throw -ExpectedMessage '*holds a shared handle*'
        $null -eq $arena.AttachShared(2) | Should -BeTrue
        $held = $first.Fork()
        $first.Set(0, 3)
        $held.Get(0) | Should -Be 2
        $first.Compact()
        $attached.Get(0) | Should -Be 3
        $null -eq $attached.Get(5) | Should -BeTrue
        { $attached.Set(5, 0) } | Should -Throw -ExpectedMessage '*index 5 is at or past the length*'
        $held.Dispose(); $attached.Dispose(); $second.Dispose(); $first.Dispose(); $arena.Dispose()
    }

    It 'reports what it holds, sweeps, and is reset and removed' {
        $path = Join-Path $script:dir 'fork-life'
        $arena = New-SubEthaForkArena -Path $path -ElementSize 8 -RootSlots 4
        $arena.Path | Should -Be $path
        $arena.RootSlots | Should -Be 4
        $h = $arena.Handle()
        $null = $h.Push([byte[]](1, 2, 3, 4, 5, 6, 7, 8))
        $use = $arena.InUse()
        $use.GetType().FullName | Should -Be 'SubEtha.ForkInUse'
        $use.Records | Should -BeGreaterThan 0
        $use.Nodes | Should -BeGreaterThan 0
        $use.Chunks | Should -BeGreaterThan 0
        $sweep = $arena.Sweep()
        $sweep.GetType().FullName | Should -Be 'SubEtha.ForkSweep'
        $sweep.DeadHolders | Should -Be 0
        $sweep.WalksFinished + $sweep.Unreachable + $sweep.Orphans | Should -BeGreaterOrEqual 0
        $arena.DropFailures() | Should -Be 0
        $h.Dispose()
        $arena.Dispose()
        $fresh = New-SubEthaForkArena -Path $path -ElementSize 8 -RootSlots 4 -Reset
        $fresh.InUse().Records | Should -Be 0
        $fresh.Dispose()
        $report = Remove-SubEthaForkArena -Path $path -Confirm:$false
        $report.Removed | Should -BeGreaterOrEqual 4
        $report.Missing | Should -Be 0
    }

    It 'answers null when the arena is full' {
        $arena = New-SubEthaForkArena -Path (Join-Path $script:dir 'fork-full') -ElementSize 256 -ChunkBytes 256 -Fanout 16 -MaxChunks 1
        $h = $arena.Handle()
        $landed = $h.PushMany(@(1..1100 | ForEach-Object { , [byte[]]::new(256) }))
        $landed | Should -BeLessThan 1100
        $h.Count() | Should -Be $landed
        $null -eq $h.Push([byte[]]::new(256)) | Should -BeTrue
        $h.Dispose()
        $arena.Dispose()
    }
}

Describe 'SubEtha.LinkedList' {
    It 'links at both ends and by node index' {
        $l = New-SubEthaLinkedList -Path (Join-Path $script:dir 'list') -Capacity 8 -ElementSize 4
        $l.Count() | Should -Be 0
        $b = $l.PushBack('bbbb')
        $null = $l.PushFront('aaaa')
        $l.PushBackMany(@('cccc', 'dddd')).Count | Should -Be 2
        $l.Count() | Should -Be 4
        Get-SEText $l.Get($b) | Should -Be 'bbbb'
        Get-SEText $l.PopFront() | Should -Be 'aaaa'
        Get-SEText $l.PopBack() | Should -Be 'dddd'
        Get-SEText $l.Remove($b) | Should -Be 'bbbb'
        $l.Count() | Should -Be 1
        Get-SEText $l.PopFront() | Should -Be 'cccc'
        $null -eq $l.PopFront() | Should -BeTrue
        $l.Dispose()
    }

    It 'reports the layout it was made with, which another handle opens with' {
        $l = New-SubEthaLinkedList -Path (Join-Path $script:dir 'list-layout') -Capacity 4 -ElementSize 8 -Alignment 16 -Tag 0x4C535431
        $l.Alignment | Should -Be 16
        $l.Tag | Should -Be 0x4C535431
        $again = Open-SubEthaLinkedList -Path $l.Path -Capacity $l.Capacity -ElementSize $l.ElementSize -Alignment $l.Alignment -Tag $l.Tag
        $again.Alignment | Should -Be 16
        $again.Tag | Should -Be 0x4C535431
        { Open-SubEthaLinkedList -Path $l.Path -Capacity $l.Capacity -ElementSize $l.ElementSize -Alignment $l.Alignment -ErrorAction Stop } |
            Should -Throw
        $again.Dispose()
        $l.Dispose()
    }
}

Describe 'SubEtha.Slab' {
    It 'reads and writes slots and counts their writes' {
        $path = Join-Path $script:dir 'slab'
        $s = New-SubEthaSlab -Path $path -Capacity 4 -ElementSize 2
        $s.Writable | Should -BeTrue
        $v0 = $s.SlotVersion(1)
        $s.Set(1, 'ab')
        $s.SlotVersion(1) | Should -BeGreaterThan $v0
        Get-SEText $s.Get(1) | Should -Be 'ab'
        $s.WriteRange(2, (ConvertTo-SEBytes 'cdef')) | Should -Be 2
        ConvertFrom-SEBytes $s.ReadRange(1, 3) | Should -Be 'abcdef'
        { $s.Get(9) } | Should -Throw
        $s.Flush()
        $ro = Open-SubEthaSlab -Path $path -Capacity 4 -ElementSize 2 -ReadOnly
        $ro.Writable | Should -BeFalse
        Get-SEText $ro.Get(2) | Should -Be 'cd'
        $ro.Dispose()
        $s.Dispose()
    }

    It 'reports the layout it was made with, which a reader opens with' {
        $s = New-SubEthaSlab -Path (Join-Path $script:dir 'slab-layout') -Capacity 4 -ElementSize 8 -Alignment 16 -Tag 0x534C4142
        $s.ElementSize | Should -Be 8
        $s.Alignment | Should -Be 16
        $s.Tag | Should -Be 0x534C4142
        $ro = Open-SubEthaSlab -Path $s.Path -Capacity $s.Capacity -ElementSize $s.ElementSize -Alignment $s.Alignment -Tag $s.Tag -ReadOnly
        $ro.Alignment | Should -Be 16
        $ro.Tag | Should -Be 0x534C4142
        { Open-SubEthaSlab -Path $s.Path -Capacity $s.Capacity -ElementSize $s.ElementSize -Alignment $s.Alignment -ReadOnly -ErrorAction Stop } |
            Should -Throw
        $plain = New-SubEthaSlab -Path (Join-Path $script:dir 'slab-plain') -Capacity 4 -ElementSize 8
        $plain.Alignment | Should -Be 1
        $plain.Tag | Should -Be 0
        $plain.Dispose()
        $ro.Dispose()
        $s.Dispose()
    }
}

Describe 'SubEtha.BTreeMap' {
    It 'keeps keys in byte order' {
        $m = New-SubEthaBTreeMap -Path (Join-Path $script:dir 'btree') -Capacity 16 -KeySize 2 -ValueSize 4
        $m.Count() | Should -Be 0
        $null -eq $m.Insert('bb', 'two_') | Should -BeTrue
        $null -eq $m.Insert('aa', 'one_') | Should -BeTrue
        Get-SEText $m.Insert('bb', 'TWO_') | Should -Be 'two_'
        $m.InsertMany(@('cc', 'dd'), @('thre', 'four')) | Should -Be 2
        $m.Count() | Should -Be 4
        $m.Nodes() | Should -BeGreaterThan 0
        Get-SEText $m.Get('bb') | Should -Be 'TWO_'
        $null -eq $m.Get('zz') | Should -BeTrue
        $m.Contains('cc') | Should -BeTrue
        $m.First().GetType().FullName | Should -Be 'SubEtha.Pair'
        Get-SEText $m.First().Key | Should -Be 'aa'
        Get-SEText $m.Last().Value | Should -Be 'four'
        Get-SEText $m.Remove('aa') | Should -Be 'one_'
        $null -eq $m.Remove('aa') | Should -BeTrue
        $m.Clear()
        $m.Count() | Should -Be 0
        $null -eq $m.First() | Should -BeTrue
        $m.Flush()
        $m.Dispose()
    }
}

Describe 'SubEtha.HashMap' {
    It 'inserts, updates, exchanges and removes' {
        $m = New-SubEthaHashMap -Path (Join-Path $script:dir 'hash') -Capacity 8 -KeySize 4 -ValueSize 4
        $m.Insert('key1', 'val1') | Should -Be ([SubEtha.InsertOutcome]::Inserted)
        $m.Insert('key1', 'val2') | Should -Be ([SubEtha.InsertOutcome]::Updated)
        $m.InsertMany(@('key2', 'key3'), @('v002', 'v003')) | Should -Be 2
        $m.Count | Should -Be 3
        Get-SEText $m.Get('key1') | Should -Be 'val2'
        $many = $m.GetMany(@('key2', 'none'))
        Get-SEText $many[0] | Should -Be 'v002'
        $null -eq $many[1] | Should -BeTrue
        $m.Contains('key3') | Should -BeTrue
        $x = $m.CompareExchange('key1', 'val2', 'val9')
        $x.GetType().FullName | Should -Be 'SubEtha.Exchange'
        $x.Swapped | Should -BeTrue
        Get-SEText $x.Found | Should -Be 'val2'
        $y = $m.CompareExchange('key1', 'val2', 'val0')
        $y.Swapped | Should -BeFalse
        Get-SEText $y.Found | Should -Be 'val9'
        Get-SEText $m.Take('key1') | Should -Be 'val9'
        $null -eq $m.Take('key1') | Should -BeTrue
        $m.Tombstones() | Should -BeGreaterOrEqual 0
        $m.Clear()
        $m.Count | Should -Be 0
        $m.Dispose()
    }

    It 'is a dictionary: indexed, added to atomically, enumerated, and one object in the pipeline' {
        $m = New-SubEthaHashMap -Path (Join-Path $script:dir 'hash-dict') -Capacity 8 -KeySize 2 -ValueSize 2
        $m -is [System.Collections.IDictionary] | Should -BeTrue
        $m['aa'] = 'v1'
        $m.Add('bb', 'v2')
        { $m.Add('bb', 'v3') } | Should -Throw -ExpectedMessage '*the map holds this key already*'
        Get-SEText $m['bb'] | Should -Be 'v2' -Because 'a refused Add writes nothing'
        $null -eq $m['zz'] | Should -BeTrue
        $m.Count | Should -Be 2
        $m.ContainsKey('aa') | Should -BeTrue
        $m.Contains('zz') | Should -BeFalse
        @($m | ForEach-Object { $_ }).Count | Should -Be 1 -Because 'the pipeline passes a dictionary whole'
        $m.Path | Should -BeLike '*hash-dict*' -Because 'a property name that is no key reads the property'
        ($m.Keys | ForEach-Object { Get-SEText $_ } | Sort-Object) -join ',' | Should -Be 'aa,bb'
        ($m.Values | ForEach-Object { Get-SEText $_ } | Sort-Object) -join ',' | Should -Be 'v1,v2'
        $seen = foreach ($e in $m.GetEnumerator()) { "$(Get-SEText $e.Key)=$(Get-SEText $e.Value)" }
        ($seen | Sort-Object) -join ',' | Should -Be 'aa=v1,bb=v2'
        $copied = [object[]]::new(2)
        $m.CopyTo($copied, 0)
        $copied[0].GetType().FullName | Should -Be 'System.Collections.DictionaryEntry'
        $m.IsReadOnly | Should -BeFalse
        $m.IsFixedSize | Should -BeFalse
        $m.IsSynchronized | Should -BeTrue
        $m.Remove('aa') | Should -BeTrue
        $m.Remove('aa') | Should -BeFalse
        $m.Count | Should -Be 1
        $m.Dispose()
    }
}

Describe 'SubEtha.MpscPool' {
    It 'drains every producer through one consumer' {
        $pool = New-SubEthaMpscPool -Path (Join-Path $script:dir 'mpsc') -Producers 2 -Capacity 8
        $pool.GetType().FullName | Should -Be 'SubEtha.MpscPool'
        $pool.Producers.Count | Should -Be 2
        $pool.Producers[0].GetType().FullName | Should -Be 'SubEtha.MpscProducer'
        $pool.Consumer.GetType().FullName | Should -Be 'SubEtha.MpscConsumer'
        $pool.Producers[0].Index | Should -Be 0
        $pool.Producers[1].Capacity | Should -Be 8
        $pool.Consumer.Producers | Should -Be 2
        $pool.Producers[0].Push('a') | Should -BeTrue
        $pool.Producers[1].PushMany(@('b', 'c')) | Should -Be 2
        $pool.Consumer.ApproxLen() | Should -Be 3
        $got = $pool.Consumer.PopMany(10) | ForEach-Object { ConvertFrom-SEBytes $_ } | Sort-Object
        $got -join '' | Should -Be 'abc'
        $null -eq $pool.Consumer.Pop() | Should -BeTrue
        $pool.Consumer.Dispose()
        $pool.Producers | ForEach-Object { $_.Dispose() }
    }
}

Describe 'SubEtha.MpmcGrid' {
    It 'shares producers out among consumers' {
        $grid = New-SubEthaMpmcGrid -Path (Join-Path $script:dir 'mpmc') -Producers 2 -Consumers 2 -Capacity 8
        $grid.Producers.Count | Should -Be 2
        $grid.Consumers.Count | Should -Be 2
        $grid.Producers[0].GetType().FullName | Should -Be 'SubEtha.MpmcProducer'
        $grid.Consumers[0].GetType().FullName | Should -Be 'SubEtha.MpmcConsumer'
        $grid.Consumers[0].Rings | Should -BeGreaterThan 0
        $grid.Producers[0].Push('a') | Should -BeTrue
        $grid.Producers[1].Push('b') | Should -BeTrue
        $all = @()
        foreach ($c in $grid.Consumers) { $all += $c.PopMany(10) | ForEach-Object { ConvertFrom-SEBytes $_ } }
        ($all | Sort-Object) -join '' | Should -Be 'ab'
        { New-SubEthaMpmcGrid -Path (Join-Path $script:dir 'mpmc-bad') -Producers 1 -Consumers 2 -Capacity 8 -ErrorAction Stop } | Should -Throw
        $grid.Consumers | ForEach-Object { $_.Dispose() }
        $grid.Producers | ForEach-Object { $_.Dispose() }
    }
}

Describe 'Argument checks' {
    It 'refuses an argument out of range while binding, before any file is made' {
        $p = Join-Path $script:dir 'refused'
        $id = 'ParameterArgumentValidationError*'
        { New-SubEthaBTreeMap -Path $p -Capacity 0 -KeySize 8 -ValueSize 8 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { Open-SubEthaBTreeMap -Path $p -Capacity 0 -KeySize 8 -ValueSize 8 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { New-SubEthaMpscPool -Path $p -Producers 0 -Capacity 8 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { New-SubEthaMpmcGrid -Path $p -Producers 2 -Consumers 0 -Capacity 8 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { New-SubEthaLinkedList -Path $p -Capacity 8 -ElementSize 0 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { Open-SubEthaLinkedList -Path $p -Capacity 8 -ElementSize 8 -Alignment 12 -ErrorAction Stop } |
            Should -Throw -ErrorId $id -ExpectedMessage '*12 is not a power of two*'
        { New-SubEthaSlab -Path $p -Capacity 8 -ElementSize 4294967296 -ErrorAction Stop } | Should -Throw -ErrorId $id
        { Open-SubEthaSlab -Path $p -Capacity 8 -ElementSize 8 -Alignment 5 -ErrorAction Stop } | Should -Throw -ErrorId $id
        Get-ChildItem $script:dir -Filter 'refused*' | Should -BeNullOrEmpty
    }
}
