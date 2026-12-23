@testable import Continuum
import Observation
import Testing

@Suite("Bucket composition", .timeLimit(.minutes(1)))
struct CompositionTests {
    @Test("Composition load publishes changed input before returning and leaves a cache hit alone",
          arguments: BucketForm.allCases)
    func loadObservesOnlyChangedInputs(form: BucketForm) async {
        let bucket = Bucket(Int.self, local: .inMemory(initialValue: .available(2))).tested(as: form)
        var transforms = 0
        let composition = Composition { Input(bucket) } transform: { value in
            transforms += 1
            return value * 2
        }

        await composition.load()
        #expect(composition.value == .available(4))
        #expect(transforms == 1)

        await composition.load()
        #expect(composition.value == .available(4))
        #expect(transforms == 1)
    }

    @Test("Only declared inputs invalidate a composition")
    func explicitDependencies() async {
        let input = Preferences()
        let incidental = Preferences()
        let mapping = Preferences()
        let source = External<Int>(.init(value: .available(1), error: TestError.failed))
        var transforms = 0
        var mappings = 0
        let composition = Composition {
            Input(update: { source.update })
            Input { input.language }
        } mapFailures: { errors in
            mappings += 1
            _ = mapping.language
            return CompositionError(errors)
        } transform: { value, language in
            transforms += 1
            return "\(value):\(language):\(incidental.language)"
        }
        #expect(composition.value == .available("1:en:en"))

        incidental.language = "nl"
        mapping.language = "de"
        await composition.load()
        #expect(composition.value == .available("1:en:en"))
        #expect(transforms == 1)
        #expect(mappings == 1)

        input.language = "fr"
        await composition.load()
        #expect(composition.value == .available("1:fr:nl"))
        #expect(transforms == 2)
        #expect(mappings == 2)
    }

    @Test("A coalesced reset clears active subscribers before replacement and skips late subscribers")
    func coalescedReset() async {
        let source = ResettableSource()
        let child = Composition { Input(read: { (source.value, source.inputRevision, []) }) } transform: { $0 * 2 }
        let parent = Composition { Input(child) } transform: { $0 + 1 }
        var active = parent.makeAsyncIterator()
        #expect(success(await active.next()) == 3)

        source.replaceAfterReset(4)
        await parent.load()
        #expect(isReset(await active.next()))
        #expect(success(await active.next()) == 9)
        var late = parent.makeAsyncIterator()
        #expect(success(await late.next()) == 9)
    }

    @Test("Forwarded input errors precede a transform failure, then recover together", arguments: [false, true])
    func inputAndTransformFailures(ignoringErrors: Bool) async throws {
        let source = External<Int>(.init(value: .available(1), error: NumberedError(number: 1)))
        let secondary = External<Int>(.init(value: .unavailable, error: NumberedError(number: 2)))
        let composition = Composition {
            Input(update: { source.update })
            Input(update: { secondary.update }).optional(ignoringErrors: ignoringErrors)
        } transform: { value, extra in
            guard let extra else { throw NumberedError(number: 3) }
            return value + extra
        }
        let failures = try #require(composition.error as? CompositionError)
        let expected = ignoringErrors ? [1, 3] : [1, 2, 3]
        #expect(failures.errors.compactMap { ($0 as? NumberedError)?.number } == expected)
        #expect(!composition.value.isAvailable)

        source.error = nil
        secondary.update = .init(value: .available(4))
        await composition.load()
        #expect(composition.value == .available(5))
        #expect(composition.error == nil)
    }

    @Test("Concrete bucket values, partitions and observable values reach the transform",
          arguments: BucketForm.allCases)
    func concreteInputs(form: BucketForm) async throws {
        let user = Bucket(String.self, local: LocalSource.testStore { "Sam" }).tested(as: form)
        let favorites = Bucket(
            IdentifiedArrayOf<Favorite>.self,
            local: LocalSource.testStore { [Favorite(id: 1)] }
        ).tested(as: form)
        let partitioned = Partitioned { (_: String) in
            Bucket(
                Int.self,
                local: LocalSource.testStore { 42 }
            ).tested(as: form)
        }
        let preferences = Preferences()
        await user.load()
        await partitioned["selected"].load()
        let composition = Composition {
            Input(user)
            Input(favorites).optional()
            Input(partitioned["selected"])
            Input { preferences.language }
        } transform: { user, favorites, partition, language in
            // These annotations prove that no wrapper reaches the transform.
            let name: String = user
            let items: IdentifiedArrayOf<Favorite>? = favorites
            let count: Int = partition
            return "\(name):\(items?.count ?? 0):\(count):\(language)"
        }
        #expect(composition.value == .available("Sam:0:42:en"))
        var iterator = composition.makeAsyncIterator()
        #expect(success(await iterator.next()) == "Sam:0:42:en")
        preferences.language = "nl"
        #expect(success(await iterator.next()) == "Sam:0:42:nl")
        await favorites.load()
        #expect(success(await iterator.next()) == "Sam:1:42:nl")
        try await favorites.reset()
        #expect(success(await iterator.next()) == "Sam:0:42:nl")
    }

    @Test("Initial unavailable compositions are silent and recover after reset")
    func initialSilence() async {
        let source = External<Int>()
        let composition = Composition { Input(update: { source.update }) } transform: { $0 + 1 }
        let first = Task {
            var iterator = composition.makeAsyncIterator()
            return await iterator.next()
        }
        for _ in 0..<10 { await Task.yield() }
        source.update = .init(value: .available(1))
        #expect(success(await first.value) == 2)
        var ongoing = composition.makeAsyncIterator()
        #expect(success(await ongoing.next()) == 2)
        source.update = .init(value: .unavailable)
        #expect(isReset(await ongoing.next()))
        source.update = .init(value: .available(3))
        #expect(success(await ongoing.next()) == 4)
    }

    @Test("Required failures recover; optional failures contribute nil")
    func failures() async {
        let required = External<Int>(.init(value: .available(1)))
        let optional = External<Int>(.init(value: .unavailable, error: TestError.failed))
        let composition = Composition {
            Input(update: { required.update })
            Input(update: { optional.update }).optional()
        } transform: { $0 + ($1 ?? 0) }
        var iterator = composition.makeAsyncIterator()
        #expect(success(await iterator.next()) == 1)
        required.update = .init(value: .unavailable, error: TestError.failed)
        #expect(isFailure(await iterator.next()))
        required.update = .init(value: .available(2))
        #expect(success(await iterator.next()) == 2)
    }

    @Test("Reset clears retained presentation data before an accompanying failure")
    func resetBeforeFailure() async {
        let a = External<Int>(.init(value: .available(1)))
        let b = External<Int>(.init(value: .available(2)))
        let composition = Composition {
            Input(update: { a.update })
            Input(update: { b.update })
        } transform: { $0 + $1 }
        var iterator = composition.makeAsyncIterator()
        #expect(success(await iterator.next()) == 3)
        a.update = .init(value: .unavailable)
        b.update = .init(value: .unavailable, error: TestError.failed)
        #expect(isReset(await iterator.next()))
        #expect(isFailure(await iterator.next()))
        a.update = .init(value: .available(4))
        #expect(isFailure(await iterator.next()))
        b.update = .init(value: .available(5))
        #expect(success(await iterator.next()) == 9)
    }

    @Test("Observable update inputs gate, fail, reset, and recover from repository phase changes")
    func observableUpdateAvailability() async {
        let repository = RepositoryState<Int?>()
        let required = Composition { Input(update: { Update(value: repository.value, error: repository.error) }) } transform: { $0 ?? -2 }
        let optionalInput: Input<Int?> = Input(update: { Update(value: repository.value, error: repository.error) }).optional()
        let optional = Composition { optionalInput } transform: { $0 ?? -1 }
        #expect(!required.value.isAvailable)
        #expect(required.error == nil)
        #expect(optional.value == .available(-1))
        var requiredUpdates = required.makeAsyncIterator()
        var optionalUpdates = optional.makeAsyncIterator()
        #expect(success(await optionalUpdates.next()) == -1)

        repository.phase = .loaded(nil)
        #expect(success(await requiredUpdates.next()) == -2)
        #expect(success(await optionalUpdates.next()) == -1)
        repository.phase = .loaded(7)
        #expect(success(await requiredUpdates.next()) == 7)
        #expect(success(await optionalUpdates.next()) == 7)
        repository.phase = .failed(TestError.failed)
        #expect(isFailure(await requiredUpdates.next()))
        #expect(success(await optionalUpdates.next()) == -1)
        #expect((optional.error as? CompositionError)?.errors.first is TestError)

        repository.phase = .idle
        #expect(isReset(await requiredUpdates.next()))
        #expect(success(await optionalUpdates.next()) == -1)
        #expect(optional.error == nil)
        repository.phase = .loaded(8)
        #expect(success(await requiredUpdates.next()) == 8)
    }

    @Test("Retry keeps an observable query's load failure until success")
    func observableUpdateRetry() async {
        let (started, start) = AsyncStream<Void>.makeStream()
        let (release, unblock) = AsyncStream<Void>.makeStream()
        let repository = QuerySource<Int> { policy in
            guard policy == .remoteWhenAvailable else { throw NumberedError(number: 1) }
            start.yield(())
            for await _ in release { break }
            return 8
        }
        let composition = Composition { repository.input } transform: { $0 + 1 }

        await composition.load()
        var updates = composition.makeAsyncIterator()
        #expect(isFailure(await updates.next()))

        let retry = Task { await composition.load(using: .remoteWhenAvailable) }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        #expect(composition.isLoading)
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        #expect(((composition.error as? CompositionError)?.errors.first as? NumberedError)?.number == 1)

        unblock.yield(())
        await retry.value
        var update: Update<Int>?
        repeat { update = await updates.next() } while isFailure(update)
        #expect(success(update) == 9)
        #expect(composition.value == .available(9))
        #expect(composition.error == nil)
    }

    @Test("Nested compositions preserve an observed reset before an accompanying failure")
    func observableUpdateNestedReset() async {
        let repository = RepositoryState<Int>()
        let permissions = RepositoryState<Int>()
        repository.phase = .loaded(1)
        permissions.phase = .loaded(2)
        let inner = Composition {
            Input(update: { Update(value: repository.value, error: repository.error) })
            Input(update: { Update(value: permissions.value, error: permissions.error) })
        } transform: { $0 + $1 }
        let middle = Composition { Input(inner) } transform: { $0 * 2 }
        let outer = Composition { Input(middle) } transform: { $0 + 1 }
        var updates = outer.makeAsyncIterator()
        #expect(success(await updates.next()) == 7)

        repository.phase = .idle
        permissions.phase = .failed(TestError.failed)
        guard isReset(await updates.next()) else {
            Issue.record("Expected the reset before the failure")
            return
        }
        #expect(isFailure(await updates.next()))
        repository.phase = .loaded(3)
        permissions.phase = .loaded(4)
        #expect(success(await updates.next()) == 15)
    }

    @Test("Observable update inputs read the current outcome after coalesced writes")
    func observableUpdateCoalescing() async {
        let repository = RepositoryState<Int>()
        repository.phase = .loaded(1)
        let composition = Composition { Input(update: { Update(value: repository.value, error: repository.error) }) } transform: { $0 }
        var updates = composition.makeAsyncIterator()
        #expect(success(await updates.next()) == 1)

        repository.phase = .idle
        repository.phase = .loaded(2)
        #expect(success(await updates.next()) == 2)
    }

    @Test("Builder branches preserve typed slots, including multiple optional inputs", arguments: [false, true])
    func branches(flag: Bool) {
        let composition = Composition {
            if flag {
                Input { 1 }
                Input { "first" }
            } else {
                Input { 2 }
                Input { "second" }
            }
            if flag {
                Input { true }
                Input { 3 }
            }
        } transform: { number, text, enabled, extra in
            let optionalBool: Bool? = enabled
            let optionalInt: Int? = extra
            return "\(number + 1):\(text.uppercased()):\(optionalBool == nil):\(optionalInt == nil)"
        }
        #expect(composition.value == .available(flag ? "2:FIRST:false:false" : "3:SECOND:true:true"))
    }

    @Test("Bucket and optional partition inputs automatically use the composition load policy",
          arguments: BucketForm.allCases, [CompositionLoadPolicy.automatic, .local, .remoteWhenAvailable])
    func automaticBucketLoading(form: BucketForm, policy: CompositionLoadPolicy) async {
        let calls = LocalLoadCalls()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore {
                await calls.record("bucket")
                return 1
            },
            remote: .snapshot { 2 }
        ).tested(as: form)
        let partitioned = Partitioned { (key: String) in
            Bucket(
                String.self,
                local: LocalSource.testStore {
                    await calls.record(key)
                    return "local-\(key)"
                },
                remote: .snapshot { "remote-\(key)" }
            ).tested(as: form)
        }
        let composition = Composition {
            Input(bucket)
            Input(partitioned["selected"]).optional()
        } transform: { "\($0):\($1 ?? "none")" }
        #expect(!composition.value.isAvailable)
        #expect(composition.error == nil)
        #expect(!bucket.value.isAvailable)
        #expect(bucket.error == nil)
        #expect(!partitioned["selected"].value.isAvailable)
        #expect(partitioned["selected"].error == nil)

        await composition.load(using: policy)

        #expect(composition.value == .available(policy == .remoteWhenAvailable ? "2:remote-selected" : "1:local-selected"))
        #expect(await calls.keys == (policy == .remoteWhenAvailable ? [] : ["bucket", "selected"]))
        #expect(!partitioned["other"].value.isAvailable)
        #expect(partitioned["other"].error == nil)
        #expect(composition.error == nil)
    }

    @Test("Conditional inputs forward the requested policy only while the source is unavailable",
          arguments: BucketForm.allCases, [CompositionLoadPolicy.automatic, .local, .remoteWhenAvailable])
    func conditionalLoading(form: BucketForm, policy: CompositionLoadPolicy) async throws {
        let calls = LocalLoadCalls()
        let session = TestSession()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation },
            local: .read {
                await calls.record("local")
                return .available(1)
            } write: { $0.cacheValue },
            remote: .snapshot {
                await calls.record("remote")
                return 2
            }
        ).tested(as: form)
        let composition = Composition {
            Input(bucket, loadForwarding: .ifUnavailable).optional()
        } transform: { $0 ?? -1 }
        #expect(composition.value == .available(-1))

        await composition.load(using: policy)
        let remote = policy == .remoteWhenAvailable
        #expect(composition.value == .available(remote ? 2 : 1))
        bucket.markStale()
        await composition.load()
        await composition.load(using: .local)
        await composition.load(using: .remoteWhenAvailable)
        #expect(await calls.count(for: "local") == (remote ? 0 : 1))
        #expect(await calls.count(for: "remote") == (remote ? 1 : 0))

        try await bucket.reset()
        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.value == .available(2))
        session.generation += 1
        await composition.load(using: .local)
        #expect(composition.value == .available(1))
        #expect(await calls.count(for: "local") == (remote ? 1 : 2))
        #expect(await calls.count(for: "remote") == (remote ? 2 : 1))
    }

    @Test("Conditional loads retry missing data and keep available nil or empty snapshots",
          arguments: BucketForm.allCases)
    func conditionalAvailability(form: BucketForm) async {
        let calls = LocalLoadCalls()
        let profile = Bucket(Int?.self, remote: .snapshot {
            await calls.record("profile")
            if await calls.count(for: "profile") == 1 { throw TestError.failed }
            return nil
        }).tested(as: form)
        let items = Bucket([Int].self, local: .read {
            await calls.record("items")
            return .available([])
        } write: { $0.cacheValue }).tested(as: form)
        let composition = Composition {
            Input(profile, loadForwarding: .ifUnavailable)
            Input(items, loadForwarding: .ifUnavailable)
        } transform: { ($0 ?? 0) + $1.count }

        await composition.load(using: .remoteWhenAvailable)
        #expect(!composition.isLoaded)
        #expect(composition.error != nil)
        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.value == .available(0))
        #expect(composition.error == nil)
        await composition.load(using: .remoteWhenAvailable)
        #expect(await calls.count(for: "profile") == 2)
        #expect(await calls.count(for: "items") == 1)
    }

    @Test("Skipping a loaded input leaves a shared source available for a nested refresh",
          arguments: BucketForm.allCases)
    func mixedForwarding(form: BucketForm) async {
        let calls = LocalLoadCalls()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot {
                await calls.record("fetch")
                return 2
            }
        ).tested(as: form)
        let child = Composition { Input(bucket, loadForwarding: .always) } transform: { $0 }
        let parent = Composition {
            Input(bucket, loadForwarding: .ifUnavailable)
            Input(child)
            Input(bucket, loadForwarding: .skip)
        } transform: { $0 + $1 + $2 }
        #expect(parent.value == .available(3))
        await parent.load(using: .remoteWhenAvailable)
        #expect(parent.value == .available(6))
        #expect(await calls.count(for: "fetch") == 1)
    }

    @Test("Remote-when-available loads local-only inputs and leaves local misses unavailable",
          arguments: BucketForm.allCases)
    func mixedInputsLoadUsingAvailableSources(form: BucketForm) async {
        let local = Bucket(Int.self, local: LocalSource.testStore { 1 }).tested(as: form)
        let remote = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(10)),
            remote: .snapshot { 2 }
        ).tested(as: form)
        let missing = Bucket(Int.self).tested(as: form)
        let composition = Composition {
            Input(local)
            Input(remote)
            Input(missing).optional()
        } transform: { $0 + $1 + ($2 ?? 0) }

        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.value == .available(3))
        #expect(local.value == .available(1))
        #expect(remote.value == .available(2))
        #expect(!missing.value.isAvailable)
        #expect(missing.error == nil)
        #expect(composition.error == nil)
    }

    @Test("Required source failures block output and optional failures do not cancel siblings")
    func actionErrors() async {
        var siblingFinished = false
        let required = QuerySource<Int> { policy in
            if policy == .automatic { throw TestError.failed }
            return 1
        }
        let optional = QuerySource<Int> { _ in
            await Task.yield()
            siblingFinished = true
            throw TestError.failed
        }
        let composition = Composition {
            required.input
            optional.input.optional()
        } transform: { $0 + ($1 ?? 0) }
        await composition.load()
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        #expect(siblingFinished)
        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.value == .available(1))
        #expect((composition.error as? CompositionError)?.errors.count == 1)
    }

    @Test("A thrown transform error is a recoverable outcome")
    func transformError() async {
        let preferences = Preferences()
        let composition = Composition { Input { preferences.language } } transform: { language in
            if language == "en" { throw TestError.failed }
            return language.uppercased()
        }
        var iterator = composition.makeAsyncIterator()
        if let update = await iterator.next(), case .unavailable = update.value,
           let error = update.error as? CompositionError {
            #expect(error.errors.first is TestError)
        } else { Issue.record("Expected the mapped transform error") }
        #expect((composition.error as? CompositionError)?.errors.first is TestError)
        preferences.language = "nl"
        #expect(success(await iterator.next()) == "NL")
        #expect(composition.error == nil)
    }

    @Test("Subscribers receive independent updates and cancel independently")
    func subscribers() async {
        let source = External<Int>(.init(value: .available(1)))
        let composition = Composition { Input(update: { source.update }) } transform: { $0 + 1 }
        var a = composition.makeAsyncIterator()
        var b = composition.makeAsyncIterator()
        #expect(success(await a.next()) == 2)
        #expect(success(await b.next()) == 2)
        let cancelled = Task {
            var iterator = composition.makeAsyncIterator()
            _ = await iterator.next()
            return await iterator.next()
        }
        cancelled.cancel()
        #expect(await cancelled.value == nil)
        source.update = .init(value: .available(2))
        #expect(success(await b.next()) == 3)
    }

    @Test("Bucket loading errors recover when the bucket succeeds outside the composition",
          arguments: BucketForm.allCases)
    func bucketLoadRecovery(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 5 },
            remote: .snapshot { throw TestError.failed }
        ).tested(as: form)
        let composition = Composition {
            Input(bucket)
        } transform: { $0 + 1 }
        await composition.load(using: .remoteWhenAvailable)
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        var iterator = composition.makeAsyncIterator()
        #expect(isFailure(await iterator.next()))
        await bucket.load()
        while let update = await iterator.next() {
            if let value = success(update) {
                #expect(value == 6)
                return
            }
        }
        Issue.record("Expected the composition to recover after loading the bucket")
    }

    @Test("A failed partition refresh retains its value alongside an observation-only bucket",
          arguments: BucketForm.allCases)
    func retainedPartitionAfterCompositionLoad(form: BucketForm) async throws {
        let bucket = Partitioned { (_: String) in
            Bucket(
                Int.self,
                local: LocalSource.testStore { 10 },
                remote: .snapshot { throw TestError.failed }
            ).tested(as: form)
        }
        let partition = bucket["selected"]
        let sibling = Bucket(Int.self, local: LocalSource.testStore { 1 }, mutations: ValueEdits()).tested(as: form)
        await partition.load()
        await sibling.load()
        let composition = Composition {
            Input(partition)
            Input(sibling, loadForwarding: .skip)
        } transform: { $0 + $1 }
        var current = composition.makeAsyncIterator()
        #expect(success(await current.next()) == 11)

        await composition.load(using: .remoteWhenAvailable)
        #expect(partition.error is TestError)
        #expect(sibling.error == nil)
        #expect((composition.error as? CompositionError)?.errors.count == 1)
        #expect((composition.error as? CompositionError)?.errors.first is TestError)
        #expect(composition.value == .available(11))
        #expect(success(try await firstUpdate(composition)) == 11)

        try await sibling.write(.available(2))
        // Pending recomputations can repeat the retained success.
        while let update = await current.next() {
            guard let value = success(update) else {
                Issue.record("Expected the retained snapshot to stay available")
                break
            }
            if value == 12 { break }
        }
        #expect(composition.value == .available(12))
    }

    @Test("Overlapping loads retain loading state and ignore obsolete source outcomes",
          arguments: [false, true])
    func overlappingLoads(obsoleteLoadFails: Bool) async {
        let (started, start) = AsyncStream<Void>.makeStream()
        let (release, unblock) = AsyncStream<Void>.makeStream()
        let source = QuerySource { policy in
            guard policy == .automatic else { throw NumberedError(number: 2) }
            start.yield(())
            for await _ in release { break }
            if obsoleteLoadFails { throw NumberedError(number: 1) }
            return 1
        }
        let composition = Composition { source.input } transform: { $0 + 1 }
        let first = Task { await composition.load() }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        #expect(composition.isLoading)
        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.isLoading)
        unblock.yield(())
        await first.value
        #expect(!composition.isLoading)
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        #expect(((composition.error as? CompositionError)?.errors.first as? NumberedError)?.number == 2)
    }

    @Test("Cancellation reaches a retry and preserves its previous error")
    func cancellation() async {
        let (started, start) = AsyncStream<Void>.makeStream()
        let (blocked, _) = AsyncStream<Void>.makeStream()
        var cancelled = false
        let source = QuerySource { policy in
            guard policy == .remoteWhenAvailable else { throw TestError.failed }
            start.yield(())
            for await _ in blocked {}
            cancelled = Task.isCancelled
            return 1
        }
        let composition = Composition { source.input } transform: { $0 + 1 }
        await composition.load()
        let loading = Task { await composition.load(using: .remoteWhenAvailable) }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        loading.cancel()
        await loading.value
        #expect(cancelled)
        #expect(!composition.isLoading)
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        #expect((composition.error as? CompositionError)?.errors.first is TestError)
    }

    @Test("Cancelling a top-level load cancels a shared child's source")
    func sharedChildCancellation() async {
        let (started, start) = AsyncStream<Void>.makeStream()
        var calls = 0
        var cancelled = false
        let source = QuerySource(initial: .init(value: .available(1))) { _ in
            calls += 1
            start.yield(())
            do {
                try await Task.sleep(for: .seconds(5))
            } catch {
                cancelled = Task.isCancelled
                throw error
            }
            return 1
        }
        let child = Composition { source.input } transform: { $0 }
        let parent = Composition {
            Input(child)
            Input(child)
        } transform: { $0 + $1 }

        let loading = Task { await parent.load() }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        loading.cancel()
        await loading.value

        #expect(calls == 1)
        #expect(cancelled)
        #expect(!child.isLoading)
        #expect(!parent.isLoading)
        #expect(parent.error == nil)
        #expect(parent.value == .available(2))
    }

    @Test("Domain nil is a successful concrete value")
    func domainNil() {
        let composition = Composition {
            Input { Optional<Int>.none }
        } transform: { value in value == nil }
        #expect(composition.value == .available(true))
    }

    @Test("Optional-valued snapshots flatten only when the dependency is optional", arguments: BucketForm.allCases)
    func flattenedOptional(form: BucketForm) async throws {
        let bucket = Bucket(Int?.self, local: LocalSource.availabilityFixture { .available(nil) }, mutations: ValueEdits())
            .tested(as: form)
        let descriptor = Input(bucket).optional()
        // Infer the overload first, then verify its exact type without context.
        let _: Input<Int?> = descriptor
        let repeated = descriptor.optional()
        let _: Input<Int?> = repeated
        let composition = Composition { descriptor } transform: { value in
            let concrete: Int? = value
            return concrete ?? -1
        }
        #expect(composition.value == .available(-1))
        var iterator = composition.makeAsyncIterator()
        #expect(success(await iterator.next()) == -1)
        await bucket.load()
        #expect(success(await iterator.next()) == -1)
        try await bucket.write(.available(Optional.some(7)))
        #expect(success(await iterator.next()) == 7)
        try await bucket.reset()
        #expect(success(await iterator.next()) == -1)
    }

    @Test("An optional input supplies a fallback and forwards failures by default")
    func optionalRequirement() async {
        let source = External<Int?>()
        let required = Composition { Input(update: { source.update }) } transform: { $0 ?? -1 }
        let relaxed = Composition { Input(update: { source.update }).optional() } transform: { $0 ?? -1 }
        #expect(!required.value.isAvailable)
        #expect(required.error == nil)
        #expect(relaxed.value == .available(-1))
        var iterator = required.makeAsyncIterator()
        source.update = .init(value: .available(nil))
        #expect(success(await iterator.next()) == -1)
        source.update = .init(value: .unavailable, error: TestError.failed)
        #expect(isFailure(await iterator.next()))
        var optionalUpdates = relaxed.makeAsyncIterator()
        #expect(success(await optionalUpdates.next()) == -1)
        #expect((relaxed.error as? CompositionError)?.errors.first is TestError)
    }

    @Test("Flattened optional inputs retain loading and can omit errors", arguments: [false, true])
    func flattenedLoading(ignoringErrors: Bool) async {
        var calls = 0
        let source = QuerySource<String?>(initial: .init(value: .available("en"))) { policy in
            if case .remoteWhenAvailable = policy { calls += 1 }
            throw TestError.failed
        }
        let input = source.input
        let optionalInput = input.optional(ignoringErrors: ignoringErrors)
        let _: Input<String?> = optionalInput
        let composition = Composition { optionalInput } transform: { $0 ?? "missing" }
        #expect(composition.value == .available("en"))
        await composition.load(using: .remoteWhenAvailable)
        #expect(calls == 1)
        #expect(composition.value == .available("missing"))
        #expect(source.error is TestError)
        #expect((composition.error == nil) == ignoringErrors)
    }

    @Test("Ignoring a missing snapshot's error preserves conditional retries and invalidation",
          arguments: BucketForm.allCases)
    func ignoredLoadError(form: BucketForm) async throws {
        let session = TestSession()
        let calls = LocalLoadCalls()
        let bucket = Bucket(Int.self, invalidationKey: { session.generation }, remote: .snapshot {
            await calls.record("fetch")
            if await calls.count(for: "fetch") == 1 { throw TestError.failed }
            return 7
        }).tested(as: form)
        let composition = Composition {
            Input(bucket, loadForwarding: .ifUnavailable).optional(ignoringErrors: true)
        } mapFailures: { errors in
            Issue.record("Ignored errors reached the mapper")
            return CompositionError(errors)
        } transform: { $0 ?? -1 }

        await composition.load()
        #expect(bucket.error is TestError)
        #expect(composition.error == nil)
        var updates = composition.makeAsyncIterator()
        let update = try #require(await updates.next())
        #expect(update.value == .available(-1))
        #expect(update.error == nil)

        await composition.load()
        #expect(composition.value == .available(7))
        #expect(bucket.error == nil)
        await composition.load(using: .remoteWhenAvailable)
        #expect(await calls.count(for: "fetch") == 2)
        session.generation += 1
        #expect(composition.value == .available(-1))
    }

    @Test("A failed refresh keeps its snapshot and only the selected input omits the error",
          arguments: BucketForm.allCases)
    func ignoredRefreshError(form: BucketForm) async {
        let bucket = Bucket(Int.self, local: .inMemory(initialValue: .available(7)), remote: .snapshot {
            throw TestError.failed
        }).tested(as: form)
        let quiet = Composition { Input(bucket).optional(ignoringErrors: true) } transform: { $0 ?? -1 }
        let parent = Composition {
            Input(quiet)
            Input(bucket).optional()
        } transform: { $0 + ($1 ?? 0) }

        await parent.load(using: .remoteWhenAvailable)
        #expect(bucket.error is TestError)
        #expect(quiet.value == .available(7))
        #expect(quiet.error == nil)
        #expect(parent.value == .available(14))
        #expect((parent.error as? CompositionError)?.errors.count == 1)
    }

    @Test("Nested compositions preserve reset before failure through multiple levels")
    func nestedReset() async {
        let user = External<Int>(.init(value: .available(1)))
        let permissions = External<Int>(.init(value: .available(2)))
        let inner = Composition {
            Input(update: { user.update })
            Input(update: { permissions.update })
        } transform: { $0 + $1 }
        let middle = Composition { Input(inner) } transform: { $0 * 2 }
        let outer = Composition { Input(middle) } transform: { $0 + 1 }
        var iterator = outer.makeAsyncIterator()
        #expect(success(await iterator.next()) == 7)
        // The inner composition publishes both updates in a single synchronous
        // evaluation; its state already reflects the failure when parents read it.
        user.update = .init(value: .unavailable)
        permissions.update = .init(value: .unavailable, error: TestError.failed)
        #expect(isReset(await iterator.next()))
        #expect(isFailure(await iterator.next()))
        user.update = .init(value: .available(3))
        permissions.update = .init(value: .available(4))
        #expect(success(await iterator.next()) == 15)
    }

    @Test("Optional nested compositions consume resets and errors as nil")
    func optionalNestedReset() async {
        let a = External<Int>(.init(value: .available(1)))
        let b = External<Int>(.init(value: .available(2)))
        let inner = Composition {
            Input(update: { a.update })
            Input(update: { b.update })
        } transform: { $0 + $1 }
        let middle = Composition { Input(inner).optional() } transform: { $0 ?? -1 }
        let outer = Composition { Input(middle) } transform: { $0 * 2 }
        var iterator = outer.makeAsyncIterator()
        #expect(success(await iterator.next()) == 6)
        a.update = .init(value: .unavailable)
        b.update = .init(value: .unavailable, error: TestError.failed)
        #expect(success(await iterator.next()) == -2)
        a.update = .init(value: .available(4))
        b.update = .init(value: .available(5))
        #expect(success(await iterator.next()) == 18)
    }

    @Test("Nested inputs forward the policy unless loading is disabled",
          arguments: [CompositionLoadPolicy.automatic, .local, .remoteWhenAvailable])
    func nestedLoading(policy: CompositionLoadPolicy) async {
        var policies: [CompositionLoadPolicy] = []
        let source = QuerySource { policy in
            policies.append(policy)
            return 4
        }
        let inner = Composition { source.input } transform: { $0 * 2 }
        let passive = Composition { Input(inner, loadForwarding: .skip) } transform: { $0 + 1 }
        await passive.load(using: policy)
        #expect(policies.isEmpty)
        #expect(!passive.value.isAvailable)
        #expect(passive.error == nil)
        let middle = Composition { Input(inner) } transform: { $0 }
        let outer = Composition { Input(middle) } transform: { $0 + 1 }
        let first = Task {
            var iterator = outer.makeAsyncIterator()
            return await iterator.next()
        }
        #expect(!outer.value.isAvailable)
        #expect(outer.error == nil)
        await outer.load(using: policy)
        #expect(success(await first.value) == 9)
        #expect(outer.value == .available(9))
        await passive.load(using: policy)
        #expect(passive.value == .available(9))
        #expect(policies == [policy])

    }

    @Test("A nested composition with a retained value and a refresh error is still available")
    func conditionalChild() async {
        let calls = LocalLoadCalls()
        let source = Bucket(Int.self, remote: .snapshot {
            await calls.record("fetch")
            if await calls.count(for: "fetch") > 1 { throw TestError.failed }
            return 5
        })
        let child = Composition { Input(source) } transform: { $0 * 2 }
        let parent = Composition { Input(child, loadForwarding: .ifUnavailable) } transform: { $0 }
        await parent.load()
        #expect(parent.value == .available(10))
        await child.load(using: .remoteWhenAvailable)
        await parent.load(using: .remoteWhenAvailable)
        #expect(parent.value == .available(10))
        #expect(parent.error != nil)
        #expect(await calls.count(for: "fetch") == 2)
    }

    @Test("A child shared across branches loads once for each overlapping or subsequent call")
    func sharedChildLoading() async {
        let (started, start) = AsyncStream<Void>.makeStream()
        let (release, unblock) = AsyncStream<Void>.makeStream()
        var policies: [CompositionLoadPolicy] = []
        let source = QuerySource { policy in
            policies.append(policy)
            if policies.count == 1 {
                start.yield(())
                for await _ in release {}
            }
            return 1
        }
        let child = Composition { source.input } transform: { $0 }
        let left = Composition { Input(child) } transform: { $0 }
        let right = Composition { Input(child) } transform: { $0 }
        let parent = Composition {
            Input(left)
            Input(right)
            Input(child).optional()
        } transform: { $0 + $1 + ($2 ?? 0) }

        let first = Task { await parent.load(using: .remoteWhenAvailable) }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        #expect(parent.isLoading)
        #expect(child.isLoading)
        await parent.load(using: .remoteWhenAvailable)
        #expect(parent.isLoading)
        #expect(child.isLoading)
        unblock.finish()
        await first.value
        #expect(!parent.isLoading)
        #expect(!child.isLoading)
        #expect(policies == [.remoteWhenAvailable, .remoteWhenAvailable])

        await parent.load()
        #expect(policies == [.remoteWhenAvailable, .remoteWhenAvailable, .automatic])
        #expect(parent.value == .available(3))
    }

    @Test("External source loads are deduplicated by source identity across inputs")
    func sharedExternalSourceLoading() async {
        var policies: [CompositionLoadPolicy] = []
        let source = QuerySource { policy in
            policies.append(policy)
            return 3
        }
        let child = Composition { source.input } transform: { $0 }
        let parent = Composition {
            Input(child)
            source.input
            source.input.optional()
        } transform: { $0 + $1 + ($2 ?? 0) }

        let passive = Composition { Input(update: { source.update }) } transform: { $0 }
        await passive.load(using: .remoteWhenAvailable)
        #expect(policies.isEmpty)
        #expect(!passive.value.isAvailable)
        #expect(passive.error == nil)

        await parent.load(using: .local)
        #expect(policies == [.local])
        #expect(parent.value == .available(9))

        await parent.load(using: .remoteWhenAvailable)
        #expect(policies == [.local, .remoteWhenAvailable])
    }

    @Test("A later branch reuses a completed source, including a failed attempt", arguments: [false, true])
    func lateBranch(fails: Bool) async {
        var calls = 0
        let source = QuerySource<Int> { _ in
            calls += 1
            if fails { throw TestError.failed }
            return 7
        }
        let first = Composition { source.input } transform: { $0 }
        let later = Composition { source.input.optional() } transform: { $0 ?? 0 }

        // Exercise both branches in one call without relying on task scheduling.
        let context = SourceLoadContext(policy: .remoteWhenAvailable)
        await first.load(in: context)
        await later.load(in: context)
        #expect(calls == 1)
        #expect(later.value == .available(fails ? 0 : 7))
        #expect((later.error != nil) == fails)

        let publicSource: any Source<Int> = later
        await publicSource.load()
        #expect(calls == 2)
    }

    @Test("Cancelling one composition load leaves the bucket fetch available to another caller",
          arguments: BucketForm.allCases)
    func cancellationKeepsBucketFetch(form: BucketForm) async {
        let gate = OperationGate<Int>()
        let calls = LocalLoadCalls()
        let bucket = Bucket(Int.self, remote: .snapshot {
            await calls.record("fetch")
            guard await calls.count(for: "fetch") == 1 else { return -1 }
            let value = await gate.wait()
            try Task.checkCancellation()
            return value
        }).tested(as: form)
        let child = Composition { Input(bucket) } transform: { $0 * 2 }
        let parent = Composition {
            Input(child)
            Input(bucket)
        } transform: { $0 + $1 }
        let request = Task { await parent.load(using: .remoteWhenAvailable) }
        await gate.started()
        request.cancel()
        await request.value
        #expect(!parent.isLoading)
        #expect(!child.isLoading)
        #expect(bucket.isLoading)
        #expect(!bucket.isLoaded)

        await gate.finish(3)
        await child.load()
        #expect(bucket.value == .available(3))
        #expect(child.value == .available(6))
        #expect(!child.isLoading)
        #expect(await calls.count(for: "fetch") == 1)
    }

    @Test("Cancelling before load skips source work")
    func alreadyCancelledLoad() async {
        var calls = 0
        let source = QuerySource { _ in
            calls += 1
            return 1
        }
        let composition = Composition { source.input } transform: { $0 }
        let request = Task { @MainActor in await composition.load() }
        request.cancel()
        await request.value
        #expect(calls == 0)
        #expect(!composition.isLoading)
        #expect(!composition.value.isAvailable)
        #expect(composition.error == nil)
    }

    @Test("A bucket still loads through the public source contract", arguments: BucketForm.allCases)
    func bucketAsSource(form: BucketForm) async {
        let bucket = Bucket(Int.self, remote: .snapshot { 5 }).tested(as: form)
        let source: any Source<Int> = bucket

        await source.load()
        #expect(source.value == .available(5))
    }

    @Test("Built-in sources load once across direct and nested inputs per call", arguments: BucketForm.allCases)
    func sharedBucketLoading(form: BucketForm) async {
        let bucketCalls = LocalLoadCalls()
        let partitionCalls = LocalLoadCalls()
        let bucket = Bucket(
            Int.self,
            remote: .snapshot {
                await bucketCalls.record("bucket")
                return 3
            }
        ).tested(as: form)
        let partitions = Partitioned { (key: String) in
            Bucket(
                Int.self,
                remote: .snapshot {
                    await partitionCalls.record(key)
                    return 4
                }
            ).tested(as: form)
        }
        let selected = partitions["selected"]
        let other = partitions["other"]
        let child = Composition {
            Input(bucket)
            Input(selected)
        } transform: { $0 + $1 }
        let parent = Composition {
            Input(child)
            Input(bucket)
            Input(selected).optional()
            Input(other)
        } transform: { $0 + $1 + ($2 ?? 0) + $3 }

        for call in 1...2 {
            await parent.load(using: .remoteWhenAvailable)
            #expect(await bucketCalls.count(for: "bucket") == call)
            #expect(await partitionCalls.count(for: "selected") == call)
            #expect(await partitionCalls.count(for: "other") == call)
            #expect(parent.value == .available(18))
        }
    }

    @Test("Reset clears a query error and fences an already running retry")
    func queryResetDuringRetry() async {
        let (started, signal) = AsyncStream<Void>.makeStream()
        let (resume, unblock) = AsyncStream<Void>.makeStream()
        let query = QuerySource<Int> { policy in
            if policy == .remoteWhenAvailable {
                signal.yield(())
                for await _ in resume { break }
            }
            throw NumberedError(number: 1)
        }
        let composition = Composition {
            query.input
        } transform: { $0 }
        await composition.load()
        let retry = Task { await composition.load(using: .remoteWhenAvailable) }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()

        query.reset()
        unblock.finish()
        await retry.value
        #expect(!composition.value.isAvailable)
        #expect(composition.error == nil)
    }

    @Test("New parents start from the current outcome without replaying historical resets")
    func nestedResetBaseline() async {
        let a = External<Int>(.init(value: .available(1)))
        let b = External<Int>(.init(value: .available(2)))
        let inner = Composition {
            Input(update: { a.update })
            Input(update: { b.update })
        } transform: { $0 + $1 }
        var updates = inner.makeAsyncIterator()
        _ = await updates.next()
        a.update = .init(value: .unavailable)
        b.update = .init(value: .unavailable, error: TestError.failed)
        #expect(isReset(await updates.next()))
        #expect(isFailure(await updates.next()))
        let outer = Composition { Input(inner) } transform: { $0 * 2 }
        var iterator = outer.makeAsyncIterator()
        #expect(isFailure(await iterator.next()))
    }

    @Test("Buckets, partitions and compositions share observable outcomes and direct iteration",
          arguments: BucketForm.allCases)
    func uniformSources(form: BucketForm) async throws {
        let bucket = Bucket(Int.self, local: LocalSource.testStore { 3 }).tested(as: form)
        let partitions = Partitioned { (_: String) in
            Bucket(
                Int.self,
                local: LocalSource.testStore { 4 }
            ).tested(as: form)
        }
        let partition = partitions["one"]
        #expect(!bucket.value.isAvailable)
        #expect(bucket.error == nil)
        #expect(!partition.value.isAvailable)
        #expect(partition.error == nil)
        let (changes, changed) = AsyncStream<Void>.makeStream()
        withObservationTracking { _ = (bucket.value, bucket.error) } onChange: { changed.yield(()) }
        await bucket.load()
        var observed = changes.makeAsyncIterator()
        #expect(await observed.next() != nil)
        await partition.load()
        let composition = Composition { Input(bucket) } transform: { $0 + 2 }
        #expect(bucket.value == .available(3))
        #expect(partition.value == .available(4))
        #expect(success(try await firstUpdate(bucket)) == 3)
        #expect(success(try await firstUpdate(partition)) == 4)
        #expect(success(try await firstUpdate(composition)) == 5)
    }

    @Test("Every built-in update source exposes observable state", arguments: BucketForm.allCases)
    func builtInSourceObservation(form: BucketForm) async {
        let bucket = Bucket(Int.self, local: LocalSource.testStore { 1 }).tested(as: form)
        #expect(await observesSourceChange(bucket) {
            await bucket.load()
        })

        let partitions = Partitioned { (_: String) in
            Bucket(
                Int.self,
                local: LocalSource.testStore { 2 }
            ).tested(as: form)
        }
        let partition = partitions["one"]
        #expect(await observesSourceChange(partition) {
            await partition.load()
        })

        let root = Bucket(Int.self, local: LocalSource.testStore { 3 }).tested(as: form)
        let composition = Composition { Input(root) } transform: { $0 + 1 }
        #expect(await observesSourceChange(composition) {
            await root.load()
        })
    }

    @Test("Direct bucket iteration stays silent initially, emits resets and recovers",
          arguments: BucketForm.allCases)
    func directBucketReset(form: BucketForm) async throws {
        let bucket = Bucket(Int.self, local: LocalSource.testStore { 1 }, remote: .snapshot { 2 }).tested(as: form)
        let first = Task { try await firstUpdate(bucket) }
        for _ in 0..<10 { await Task.yield() }
        await bucket.load()
        #expect(success(try await first.value) == 1)
        var iterator = bucket.makeAsyncIterator()
        #expect(success(await iterator.next()) == 1)
        try await bucket.reset()
        #expect(isReset(await iterator.next()))
        #expect(!bucket.value.isAvailable)
        #expect(bucket.error == nil)
        await bucket.load(using: .remote)
        #expect(success(await iterator.next()) == 2)
    }

    @Test("A failed refresh emits one paired update without publishing a value change",
          arguments: BucketForm.allCases)
    func directBucketFailure(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw TestError.failed },
            mutations: ValueEdits()
        ).tested(as: form)
        await bucket.load()
        var iterator = bucket.makeAsyncIterator()
        #expect(success(await iterator.next()) == 1)
        let (changes, observed) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = bucket.value
            _ = bucket.isLoaded
        } onChange: {
            observed.yield(())
        }
        await bucket.load(using: .remote)
        observed.finish()
        var valueChanges = changes.makeAsyncIterator()
        #expect(await valueChanges.next() == nil)
        let failedRefresh = await iterator.next()
        #expect(success(failedRefresh) == 1)
        #expect(failedRefresh?.error is TestError)
        #expect(bucket.value == .available(1))
        #expect(bucket.error is TestError)
        await bucket.load(using: .automatic)
        #expect(bucket.value == .available(1))
        #expect(bucket.error is TestError)
        #expect(success(try await firstUpdate(bucket)) == 1)
        try await bucket.write(.available(2))
        #expect(success(await iterator.next()) == 2)
        #expect(bucket.value == .available(2))
        #expect(bucket.error is TestError)
        try await bucket.reset()
        #expect(isReset(await iterator.next()))
    }

    @Test("A failed refresh reruns the transform once with the retained bucket value",
          arguments: BucketForm.allCases)
    func bucketErrorAppearsOnce(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw TestError.failed },
            mutations: ValueEdits()
        ).tested(as: form)
        var transforms = 0
        let composition = Composition { Input(bucket) } transform: {
            transforms += 1
            return $0 * 2
        }
        var updates = composition.makeAsyncIterator()
        #expect(success(await updates.next()) == 2)
        await composition.load(using: .remoteWhenAvailable)
        let failedRefresh = await updates.next()
        #expect(success(failedRefresh) == 2)
        #expect((failedRefresh?.error as? CompositionError)?.errors.count == 1)
        #expect((composition.error as? CompositionError)?.errors.first is TestError)
        #expect(transforms == 2)
        try await bucket.write(.available(2))
        #expect(success(await updates.next()) == 4)
    }

    @Test("Direct bucket subscribers cancel independently", arguments: BucketForm.allCases)
    func directSubscribers(form: BucketForm) async throws {
        let bucket = Bucket(Int.self, local: LocalSource.testStore { 1 }, mutations: ValueEdits()).tested(as: form)
        await bucket.load()
        var other = bucket.makeAsyncIterator()
        #expect(success(await other.next()) == 1)
        let (started, start) = AsyncStream<Void>.makeStream()
        let consumer = Task {
            var iterator = bucket.makeAsyncIterator()
            _ = await iterator.next()
            start.yield(())
            return await iterator.next()
        }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        consumer.cancel()
        #expect(await consumer.value == nil)
        try await bucket.write(.available(2))
        #expect(success(await other.next()) == 2)
    }

    @Test("Releasing a direct iterator releases its retained bucket", arguments: BucketForm.allCases)
    func directIteratorLifetime(form: BucketForm) async {
        var bucket: (any Source<Int>)? = Bucket(Int.self, local: LocalSource.testStore { 1 }).tested(as: form)
        await bucket?.load()
        weak var weakBucket = bucket
        var iterator = bucket?.makeAsyncIterator()
        #expect(success(await iterator?.next()) == 1)
        bucket = nil
        #expect(weakBucket != nil)
        iterator = nil
        for _ in 0..<20 { await Task.yield() }
        #expect(weakBucket == nil)
        weakBucket = nil
    }

    @Test("The error property and stream share one mapping of all input errors")
    func failureMapping() async throws {
        let first = External<Int>(.init(value: .unavailable, error: NumberedError(number: 1)))
        let second = External<Int>(.init(value: .unavailable, error: NumberedError(number: 2)))
        let third = External<Int>(.init(value: .unavailable, error: NumberedError(number: 3)))
        let unavailable = External<Int>()
        var calls = 0
        let composition = Composition {
            Input(update: { first.update })
            Input(update: { second.update }).optional()
            Input(update: { unavailable.update })
            Input(update: { third.update })
        } mapFailures: { errors in
            calls += 1
            return MappedError(numbers: errors.compactMap { ($0 as? NumberedError)?.number })
        } transform: { first, second, _, third in first + (second ?? 0) + third }
        let mapped = try #require(composition.error as? MappedError)
        #expect(calls == 1)
        #expect(mapped.numbers == [1, 2, 3])
        var updates = composition.makeAsyncIterator()
        let update = try #require(await updates.next())
        #expect(update.value == .unavailable)
        #expect((update.error as? MappedError) === mapped)
        #expect(calls == 1)
    }

    @Test("A new source error updates the shared failure while an input is blocked")
    func failureMappingAfterSourceError() async throws {
        let retained = External<Int>(.init(value: .available(1)))
        let required = External<Int>(.init(value: .unavailable, error: NumberedError(number: 1)))
        let composition = Composition {
            Input(update: { required.update })
            Input(update: { retained.update })
        } transform: { $0 + $1 }
        var updates = composition.makeAsyncIterator()
        #expect(isFailure(await updates.next()))

        retained.error = NumberedError(number: 2)
        guard let update = await updates.next(), case .unavailable = update.value,
              let published = update.error as? CompositionError else {
            Issue.record("Expected the updated aggregate failure")
            return
        }
        let current = try #require(composition.error as? CompositionError)
        for error in [published, current] {
            #expect(error.errors.count == 2)
            #expect((error.errors.first as? NumberedError)?.number == 1)
            #expect((error.errors.last as? NumberedError)?.number == 2)
        }
    }

    @Test("The default aggregate flattens only forwarded errors in declaration order", arguments: [false, true])
    func nestedFailureMapping(ignoringErrors: Bool) {
        let first = External<Int>(.init(value: .unavailable, error: NumberedError(number: 1)))
        let second = External<Int>(.init(value: .unavailable, error: NumberedError(number: 2)))
        let third = External<Int>(.init(value: .unavailable, error: NumberedError(number: 3)))
        let child = Composition {
            Input(update: { first.update })
            Input(update: { second.update }).optional()
        } mapFailures: { _ in TestError.failed } transform: { $0 + ($1 ?? 0) }
        let parent = Composition {
            Input(child).optional(ignoringErrors: ignoringErrors)
            Input(update: { third.update }).optional()
        } transform: { ($0 ?? 0) + ($1 ?? 0) }

        #expect(child.error is TestError)
        #expect(parent.value == .available(0))
        let aggregate = parent.error as? CompositionError
        let expected = ignoringErrors ? [3] : [1, 2, 3]
        #expect(aggregate?.errors.compactMap { ($0 as? NumberedError)?.number } == expected)
    }

    @Test("An error-only change reruns each transform in a nested composition", arguments: [
        ErrorTransition(before: nil, after: 1),
        ErrorTransition(before: 1, after: 2),
        ErrorTransition(before: 1, after: nil),
    ])
    fileprivate func observesSourceErrors(_ transition: ErrorTransition) async {
        let source = External<Int>(.init(value: .available(1)))
        source.error = transition.before.map(NumberedError.init(number:))
        var childTransforms = 0
        let child = Composition { Input(update: { source.update }) } transform: { value in
            childTransforms += 1
            return value
        }
        var parentTransforms = 0
        let composition = Composition { Input(child) } transform: { value in
            parentTransforms += 1
            return value
        }
        var updates = composition.makeAsyncIterator()
        #expect(success(await updates.next()) == 1)
        let (errorChanges, observedError) = AsyncStream<Void>.makeStream()
        withObservationTracking { _ = composition.error } onChange: {
            observedError.yield(())
        }

        source.error = transition.after.map(NumberedError.init(number:))
        await composition.load()
        observedError.finish()
        var observed = errorChanges.makeAsyncIterator()
        #expect(await observed.next() != nil)
        #expect(composition.value == .available(1))
        #expect(childTransforms == 2)
        #expect(parentTransforms == 2)

        // A later value update lets the test fail promptly if the resend is missing.
        source.update = .init(value: .available(2))
        let update = await updates.next()
        #expect(success(update) == 1)
        let reported = (update?.error as? CompositionError)?.errors.first as? NumberedError
        #expect(reported?.number == transition.after)
        if transition.after == nil { #expect(composition.error == nil) }
    }

    @Test("Invalidating an observed error can emit the same value again")
    func filteredErrorInvalidation() async {
        let source = FilteredErrorSource()
        let composition = Composition { Input(update: { Update(value: source.value, error: source.error) }) } transform: { $0 }
        var updates = composition.makeAsyncIterator()
        #expect(success(await updates.next()) == 1)

        source.failure = NumberedError(number: 0)
        await composition.load()
        #expect(composition.error == nil)

        source.value = .available(2)
        let repeated = await updates.next()
        #expect(success(repeated) == 1)
        #expect(repeated?.error == nil)
        #expect(success(await updates.next()) == 2)
    }

    @Test("An error-only change while unavailable reaches the stream")
    func unavailableWithErrorEmits() async {
        let source = External<Int>(.init(value: .available(1)))
        let composition = Composition { Input(update: { source.update }) } transform: { $0 }
        var updates = composition.makeAsyncIterator()
        #expect(success(await updates.next()) == 1)

        source.update = .init(value: .unavailable)
        #expect(isReset(await updates.next()))

        source.error = TestError.failed
        await composition.load()
        #expect(!composition.value.isAvailable)
        #expect(composition.error != nil)
        #expect((composition.error as? CompositionError)?.errors.first is TestError)
        #expect(isFailure(await updates.next()))

        source.update = .init(value: .available(2))
        #expect(success(await updates.next()) == 2)
    }

    @Test("Releasing an iterator releases its subscription and retained composition")
    func iteratorLifetime() async {
        var source: External<Int>? = External(.init(value: .available(1)))
        var composition: Composition<Int>? = Composition {
            Input(update: { [source = source!] in source.update })
        } transform: { $0 + 1 }
        weak var weakComposition = composition
        weak var weakSource = source
        var iterator = composition?.makeAsyncIterator()
        #expect(success(await iterator?.next()) == 2)
        composition = nil
        source = nil
        #expect(weakComposition != nil)
        iterator = nil
        for _ in 0..<10 { await Task.yield() }
        #expect(weakComposition == nil)
        #expect(weakSource == nil)
        weakComposition = nil
        weakSource = nil
    }

    @Test("Observation does not retain an abandoned composition or its dependencies")
    func lifetime() async {
        var source: External<Int>? = External(.init(value: .available(1)))
        weak var weakSource = source
        var composition: Composition<Int>? = Composition {
            Input(update: { [source = source!] in source.update })
        } transform: { $0 + 1 }
        weak var weakComposition = composition
        #expect(composition?.value == .available(2))
        composition = nil
        source = nil
        #expect(weakComposition == nil)
        #expect(weakSource == nil)
        weakSource = nil
        weakComposition = nil
    }
}

nonisolated private struct Favorite: Identifiable, Sendable { let id: Int }
private enum TestError: Error { case failed }

private actor LocalLoadCalls {
    private var counts: [String: Int] = [:]

    var keys: Set<String> { Set(counts.keys) }

    func record(_ key: String) {
        counts[key, default: 0] += 1
    }

    func count(for key: String) -> Int { counts[key, default: 0] }
}

@MainActor @Observable
private final class Preferences { var language = "en" }

@MainActor @Observable
private final class RepositoryState<Value: Sendable> {
    enum Phase {
        case idle
        case loaded(Value)
        case failed(any Error)
    }

    var phase: Phase = .idle

    var value: Availability<Value> {
        guard case .loaded(let value) = phase else { return .unavailable }
        return .available(value)
    }

    var error: (any Error)? {
        guard case .failed(let error) = phase else { return nil }
        return error
    }
}

@MainActor @Observable
private final class External<T: Sendable> {
    var value: Availability<T>
    var error: (any Error)?
    var update: Update<T> {
        get { .init(value: value, error: error) }
        set {
            value = newValue.value
            error = newValue.error
        }
    }

    init(_ update: Update<T> = .init(value: .unavailable)) {
        value = update.value
        error = update.error
    }
}

@MainActor @Observable
private final class ResettableSource {
    var inputRevision = InputRevision()
    var value: Availability<Int> = .available(1)
    let error: (any Error)? = nil

    func replaceAfterReset(_ value: Int) {
        inputRevision.reset &+= 1
        self.value = .unavailable
        self.value = .available(value)
    }
}

@MainActor @Observable
private final class FilteredErrorSource {
    var value: Availability<Int> = .available(1)
    var failure: NumberedError?
    var error: (any Error)? { failure?.number == 0 ? nil : failure }
}

private nonisolated struct ErrorTransition: Sendable {
    let before: Int?
    let after: Int?
}

private func success<T>(_ update: Update<T>?) -> T? {
    guard case .available(let value)? = update?.value else { return nil }
    return .some(value)
}
private func isReset<T>(_ update: Update<T>?) -> Bool {
    update?.isIdle == true
}
private func isFailure<T>(_ update: Update<T>?) -> Bool {
    update?.value.isAvailable == false && update?.error != nil
}

@MainActor @Observable
private final class QuerySource<Value: Sendable> {
    var value: Availability<Value> { update.value }
    var error: (any Error)? { update.error }
    private(set) var update: Update<Value>
    var input: Input<Value> {
        Input(id: self, update: { self.update }, load: load)
    }
    private var generation: UInt = 0
    private let fetch: @MainActor (CompositionLoadPolicy) async throws -> Value

    init(
        initial: Update<Value> = .init(value: .unavailable),
        fetch: @escaping @MainActor (CompositionLoadPolicy) async throws -> Value
    ) {
        self.update = initial
        self.fetch = fetch
    }

    func load(_ policy: CompositionLoadPolicy) async {
        generation &+= 1
        let request = generation
        do {
            let value = try await fetch(policy)
            guard generation == request, !Task.isCancelled else { return }
            update = .init(value: .available(value))
        } catch {
            guard generation == request, !Task.isCancelled, !(error is CancellationError) else { return }
            update = .init(value: .unavailable, error: error)
        }
    }

    func reset() {
        generation &+= 1
        update = .init(value: .unavailable)
    }
}

private struct NumberedError: Error { let number: Int }
private nonisolated final class MappedError: Error {
    let numbers: [Int]
    init(numbers: [Int]) { self.numbers = numbers }
}


@concurrent private func firstUpdate<Source: AsyncSequence & Sendable>(_ source: Source) async throws -> Update<Int>?
where Source.Element == Update<Int> {
    for try await update in source { return update }
    return nil
}

@MainActor
private func observesSourceChange<S: Source>(
    _ source: S,
    change: @MainActor () async -> Void
) async -> Bool {
    let (events, changed) = AsyncStream<Void>.makeStream()
    withObservationTracking {
        _ = (source.value, source.error)
    } onChange: {
        changed.yield(())
        changed.finish()
    }
    var iterator = events.makeAsyncIterator()
    await change()
    return await iterator.next() != nil
}
